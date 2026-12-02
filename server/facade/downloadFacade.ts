import { ChildProcess } from 'child_process';
import fs from 'fs/promises';
import path from 'path';

import { progressRegex, timestampFile } from '../constants/iPlayarrConstants';
import configService from '../service/configService';
import AbstractDownloadService from '../service/download/AbstractDownloadService';
import GetIplayerDownloadService from '../service/download/GetIplayerDownloadService';
import YTDLPDownloadService from '../service/download/YTDLPDownloadService';
import historyService from '../service/historyService';
import loggingService from '../service/loggingService';
import metricsService from '../service/metricsService';
import queueService from '../service/queueService';
import socketService from '../service/socketService';
import { DownloadDetails } from '../types/DownloadDetails';
import { DownloadClient } from '../types/enums/DownloadClient';
import { IplayarrParameter } from '../types/IplayarrParameters';
import { LogLine, LogLineLevel } from '../types/LogLine';
import { convertToMB, copyWithFallbackAsync, getETA } from '../utils/Utils';

const GEOLOCATION_HINT =
    'The BBC rejected this request because of where it came from. iPlayer only works from a UK IP address, ' +
    'so if iPlayarr runs behind a VPN check that it exits in the UK and that this container is the one routed through it.';

const GONE_HINT =
    'The BBC returned 410 Gone for this programme. That can mean it has been replaced with a revised version or ' +
    'is not available to your connection. Try again later, check the VPN/location, or switch the Download Client to yt-dlp in Settings.';

/** A short explanation for download output that matches a well known cause, if there is one. */
export const knownProblemHint = (text: string): string | undefined => {
    if (/geolocation|geo-?restrict|not available in your (country|region)/i.test(text)) {
        return GEOLOCATION_HINT;
    }
    if (/\b410[:\s]+gone\b/i.test(text)) {
        return GONE_HINT;
    }
    return undefined;
};

async function statIfPresent(file: string) {
    try {
        return await fs.stat(file);
    } catch (err: any) {
        if (err.code !== 'ENOENT') throw err;
        return undefined;
    }
}

class DownloadFacade {
    async download(pid: string): Promise<ChildProcess> {
        const pidDir: string = await this.#createPidDirectory(pid);
        const service: AbstractDownloadService = await this.#getService();
        const process: ChildProcess = await service.download(pid, pidDir);

        let processError: Error | undefined;
        process.on('error', (err) => {
            processError = err;
            loggingService.error(pid, `Download process error: ${err.message}`);
        });
        process.stderr?.on('data', (data) => this.#processError(pid, data));
        process.stdout?.on('data', (data) => this.#processOutput(pid, data));
        process.on('close', (code) => this.#processComplete(pid, pidDir, code, service, processError)
            .catch((err) => loggingService.error(pid, `Could not finalize download: ${err}`)));

        return process;
    }

    #processError(pid: string, data: any): void {
        const text = data.toString().trim();
        if (text) {
            loggingService.error(pid, text);
            this.#hintAtKnownProblems(pid, text);
        }
    }

    // Downloads that fail because of where iPlayarr is running look the same as any other failure in the logs,
    // so point at the usual cause once per download rather than once per retry.
    #hintAtKnownProblems(pid: string, text: string): void {
        if (this.#hinted.has(pid)) {
            return;
        }
        const hint = knownProblemHint(text);
        if (hint) {
            this.#hinted.add(pid);
            loggingService.log(pid, hint);
        }
    }

    #hinted = new Set<string>();

    #processOutput(pid: string, data: any): void {
        console.log(data.toString());
        this.#hintAtKnownProblems(pid, data.toString());
        const logLine: LogLine = { level: LogLineLevel.INFO, id: pid, message: data.toString(), timestamp: new Date() };
        socketService.emit('log', logLine);
        const downloadDetails: DownloadDetails | undefined = this.#parseProgress(pid, data);
        if (downloadDetails) {
            queueService.updateQueue(pid, downloadDetails);
        }
    }

    async #processComplete(
        pid: string,
        directory: string,
        code: number | null,
        service: AbstractDownloadService,
        processError?: Error
    ): Promise<void> {
        this.#hinted.delete(pid);
        const queueItem = queueService.getFromQueue(pid);
        try {
            if (processError) throw processError;
            if (code === null) {
                metricsService.recordDownload('cancelled');
                return;
            }
            if (code !== 0) throw new Error(`Exited with code ${code}`);
            if (!queueItem) return;

            const completeDir = await configService.getParameter(IplayarrParameter.COMPLETE_DIR);
            if (!completeDir) throw new Error('COMPLETE_DIR is not configured');
            const outputFormat = await configService.getParameter(IplayarrParameter.OUTPUT_FORMAT);
            const destination = path.join(completeDir, `${queueItem.nzbName}.${outputFormat}`);
            await service.postProcess(pid, directory, code);
            await this.#copyVideo(pid, directory, destination);
            await historyService.addHistory(queueItem);
            metricsService.recordDownload('completed');

            try {
                await fs.rm(directory, { recursive: true, force: true });
            } catch (err) {
                loggingService.error(pid, `Could not clean up ${directory}: ${err}`);
            }
        } catch (err: any) {
            const message = err?.message ?? String(err);
            metricsService.recordDownload('failed', message);
            loggingService.error(pid, message);
            if (queueItem) await historyService.addFailure(queueItem, message);
        } finally {
            queueService.removeFromQueue(pid);
        }
    }

    async #copyVideo(pid: string, directory: string, destination: string): Promise<void> {
        const isVideo = (file: string) => file.endsWith('.mp4') || file.endsWith('.mkv');
        const isOriginal = (file: string) => file.endsWith('_original.mp4') || file.endsWith('_original.mkv');
        // get-iplayer's own post-processing (converting to MPEG-TS/MP4, tagging)
        // keeps running for real wall-clock time - tens of seconds for a large
        // file - after this process's 'close' event fires. Poll instead of
        // scanning once, and only accept the _original file once its size has
        // been stable for a full interval (some downloads never produce a second,
        // non-_original file at all).
        let lastOriginalSize = -1;
        const maxAttempts = 100; // ~5 minutes at 3s apart
        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
            const files = await fs.readdir(directory);
            const processedFile = files.find((file) => isVideo(file) && !isOriginal(file));
            const originalFile = files.find((file) => isVideo(file) && isOriginal(file));

            let candidate: string | undefined;
            if (processedFile) {
                candidate = processedFile;
            } else if (originalFile) {
                const size = (await statIfPresent(path.join(directory, originalFile)))?.size;
                if (size === lastOriginalSize) {
                    candidate = originalFile;
                }
                lastOriginalSize = size ?? -1;
            } else {
                lastOriginalSize = -1;
            }

            if (candidate) {
                const oldPath = path.join(directory, candidate);
                loggingService.debug(pid, `Found video file ${oldPath}, moving to ${destination}`);

                try {
                    await copyWithFallbackAsync(oldPath, destination);
                    return;
                } catch (copyErr: any) {
                    if (copyErr.code !== 'ENOENT' || await statIfPresent(oldPath)) {
                        throw copyErr;
                    }
                    // The file we picked disappeared. That means get-iplayer's post-processing
                    // (e.g. tagging) just finished and replaced it, so go back to polling and
                    // pick up the processed file rather than abandoning the download.
                    loggingService.debug(
                        pid,
                        `${oldPath} vanished before copy for '${pid}', rescanning for the processed file`
                    );
                    lastOriginalSize = -1;
                }
            }

            if (attempt < maxAttempts) {
                await new Promise((resolve) => setTimeout(resolve, 3000));
            }
        }
        throw new Error(`Download exited successfully but no video file was produced in ${directory}`);
    }

    async #getService(): Promise<AbstractDownloadService> {
        const client: DownloadClient = (await configService.getParameter(
            IplayarrParameter.DOWNLOAD_CLIENT
        )) as DownloadClient;
        switch (client) {
            case DownloadClient.YTDLP:
                return YTDLPDownloadService;
            case DownloadClient.GET_IPLAYER:
            default:
                return GetIplayerDownloadService;
        }
    }

    async #createPidDirectory(pid: string): Promise<string> {
        const downloadDir: string = (await configService.getParameter(IplayarrParameter.DOWNLOAD_DIR)) as string;
        if (!downloadDir) {
            throw new Error('DOWNLOAD_DIR is not set. Configure the download directory in Settings or via the DOWNLOAD_DIR environment variable.');
        }
        const pidDir = `${downloadDir}/${pid}`;
        await fs.mkdir(pidDir, { recursive: true });
        await fs.writeFile(`${pidDir}/${timestampFile}`, '');
        return pidDir;
    }

    #parseProgress(pid: string, data: any): DownloadDetails | undefined {
        const lines: string[] = data.toString().split('\n');
        const progressLines: string[] = lines.filter((l) => progressRegex.exec(l));
        if (progressLines.length > 0) {
            const progressLine: string = progressLines.pop() as string;
            const match = progressRegex.exec(progressLine);
            if (match) {
                // eslint-disable-next-line @typescript-eslint/no-unused-vars
                const [_, progress, size, speed, eta] = match;
                const percentFactor = (100 - parseFloat(progress)) / 100;

                const sizeLeft = size ? parseFloat(size) * percentFactor : undefined;
                const deltaDetails: Partial<DownloadDetails> = {
                    uuid: pid,
                    progress: parseFloat(progress),
                    size: convertToMB(size),
                    speed: convertToMB(speed),
                    eta: getETA(eta, convertToMB(size), convertToMB(speed), parseFloat(progress)),
                    sizeLeft,
                };

                return deltaDetails;
            }
        }
        return;
    }

    async cleanupFailedDownloads(): Promise<void> {
        const downloadDir = (await configService.getParameter(IplayarrParameter.DOWNLOAD_DIR)) as string;
        const threeHoursAgo: number = Date.now() - 3 * 60 * 60 * 1000;
        let entries;
        try {
            entries = await fs.readdir(downloadDir, { withFileTypes: true });
        } catch (err) {
            console.error('Error reading directory:', err);
            return;
        }

        for (const entry of entries) {
            if (!entry.isDirectory()) continue;

            if (queueService.getFromQueue(entry.name)) continue;

            const dirPath: string = path.join(downloadDir, entry.name);
            const filePath: string = path.join(dirPath, timestampFile);

            try {
                const stats = await fs.stat(filePath);
                if (stats.mtimeMs < threeHoursAgo) {
                    try {
                        await fs.rm(dirPath, { recursive: true, force: true });
                        loggingService.log(`Deleted old directory: ${dirPath}`);
                    } catch (err) {
                        loggingService.error(`Error deleting ${dirPath}:`, err);
                    }
                }
            } catch (err: any) {
                // Ignore missing files
                if (err.code !== 'ENOENT') console.error(`Error checking ${filePath}:`, err);
            }
        }
    }
}

export default new DownloadFacade();
