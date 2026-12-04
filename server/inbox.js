import {randomUUID, timingSafeEqual} from 'node:crypto';
import {createWriteStream, mkdirSync} from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import {Transform} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import express from 'express';

const CHUNK_BYTES = 4 * 1024 * 1024;
const HOUR = 60 * 60 * 1000;
const ID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

function tokenMatches(expected, actual) {
    if (!expected || typeof actual !== 'string') return false;
    const a = Buffer.from(expected);
    const b = Buffer.from(actual);
    return a.length === b.length && timingSafeEqual(a, b);
}

export default function createInbox(config) {
    const router = express.Router();
    const tmp = path.resolve(config.dir, 'tmp');
    const files = path.resolve(config.dir, 'files');
    const ttl = config.ttlHours * HOUR;
    const busy = new Set();
    for (const dir of [tmp, files]) mkdirSync(dir, {recursive: true, mode: 0o700});

    const partPath = id => path.join(tmp, id + '.part');
    const uploadPath = id => path.join(tmp, id + '.json');
    const filePath = id => path.join(files, id + '.bin');
    const metadataPath = id => path.join(files, id + '.json');
    const readJson = async filename => JSON.parse(await fs.readFile(filename, 'utf8'));
    const writeJson = async (filename, data) => {
        await fs.writeFile(filename + '.new', JSON.stringify(data), {mode: 0o600});
        await fs.rename(filename + '.new', filename);
    };

    async function sweep() {
        const now = Date.now();
        for (const [dir, maxAge] of [[tmp, 2 * HOUR], [files, ttl]]) {
            const names = await fs.readdir(dir);
            for (const name of names) {
                const id = name.split('.')[0];
                if (!ID.test(id) || busy.has(id)) continue;
                const filename = path.join(dir, name);
                const stat = await fs.stat(filename).catch(() => null);
                if (!stat || now - stat.mtimeMs <= maxAge || busy.has(id)) continue;
                if (dir === files && ['.bin', '.json'].includes(path.extname(name))) {
                    const metadata = await readJson(metadataPath(id)).catch(() => null);
                    if (metadata && metadata.expiresAt > now) continue;
                    if (busy.has(id)) continue;
                    await fs.rm(metadataPath(id), {force: true});
                    await fs.rm(filePath(id), {force: true});
                } else {
                    await fs.rm(filename, {force: true});
                }
            }
        }
    }
    const cleanup = () => sweep().catch(error => console.error('Inbox cleanup failed:', error.code || error.message));
    cleanup();
    setInterval(cleanup, HOUR).unref();

    router.use((req, res, next) => {
        res.set({'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff'});
        next();
    });
    const uploadAuth = (req, res, next) => {
        if (!config.uploadToken || tokenMatches(config.uploadToken, req.get('X-Inbox-Token'))) return next();
        res.sendStatus(401);
    };
    const adminAuth = (req, res, next) => {
        if (tokenMatches(config.adminToken, req.get('Authorization')?.match(/^Bearer (.+)$/i)?.[1])) return next();
        res.sendStatus(401);
    };
    const route = handler => (req, res, next) => Promise.resolve(handler(req, res, next)).catch(next);

    const withUpload = handler => route(async (req, res) => {
        const id = req.params.uploadId;
        if (!ID.test(id)) return res.sendStatus(404);
        if (busy.has(id)) return res.sendStatus(409);
        busy.add(id);
        try {
            await handler(req, res, id);
        } finally {
            busy.delete(id);
        }
    });

    router.post('/init', uploadAuth, express.json({limit: '8kb'}), route(async (req, res) => {
        const {fileName, mimeType, size, totalChunks, senderNote} = req.body ?? {};
        if (typeof fileName !== 'string' || !fileName.trim() || fileName.length > 255 ||
            /[\u0000-\u001f\u007f/\\]/.test(fileName) || fileName === '.' || fileName === '..' ||
            !Number.isSafeInteger(size) || size < 0 || totalChunks !== Math.ceil(size / CHUNK_BYTES) ||
            (senderNote != null && (typeof senderNote !== 'string' || senderNote.length > 1000))) {
            return res.sendStatus(400);
        }
        if (size > config.maxBytes) return res.sendStatus(413);
        const id = randomUUID();
        const type = typeof mimeType === 'string' && /^[\w.+-]+\/[\w.+-]+$/.test(mimeType) && mimeType.length <= 127
            ? mimeType : 'application/octet-stream';
        await fs.writeFile(partPath(id), '', {flag: 'wx', mode: 0o600});
        await writeJson(uploadPath(id), {
            id, originalName: fileName, mimeType: type, size, totalChunks,
            senderNote: senderNote ?? '', received: []
        });
        res.status(201).json({uploadId: id, chunkSize: CHUNK_BYTES, ttlHours: config.ttlHours});
    }));

    router.put('/chunk/:uploadId/:chunkIndex', uploadAuth, withUpload(async (req, res, id) => {
        const upload = await readJson(uploadPath(id));
        const index = Number(req.params.chunkIndex);
        if (!/^\d+$/.test(req.params.chunkIndex) || index >= upload.totalChunks) return res.sendStatus(400);
        if (!req.is('application/octet-stream')) return res.sendStatus(415);
        const offset = index * CHUNK_BYTES;
        const expected = Math.min(CHUNK_BYTES, upload.size - offset);
        const length = req.get('Content-Length');
        if (length && Number(length) !== expected) return res.sendStatus(400);
        if (upload.received.includes(index)) {
            req.resume();
            return res.sendStatus(204);
        }

        let bytes = 0;
        const measure = new Transform({
            transform(chunk, encoding, callback) {
                bytes += chunk.length;
                callback(bytes > expected ? new Error('Chunk exceeds expected size') : null, chunk);
            }
        });
        const writer = createWriteStream(partPath(id), {flags: 'r+', start: offset});
        const abort = () => measure.destroy(new Error('Upload interrupted'));
        const written = pipeline(measure, writer);
        req.once('aborted', abort);
        req.once('error', abort);
        if (req.aborted) abort();
        else req.pipe(measure);
        try {
            await written;
        } catch (error) {
            req.unpipe(measure);
            req.resume();
            if (req.aborted) return;
            if (bytes > expected) return res.status(413).end();
            throw error;
        } finally {
            req.off('aborted', abort);
            req.off('error', abort);
        }
        if (bytes !== expected) return res.sendStatus(400);
        upload.received.push(index);
        await writeJson(uploadPath(id), upload);
        res.sendStatus(204);
    }));

    const completeResponse = ({id, originalName, size}) => ({id, originalName, size});
    router.post('/complete/:uploadId', uploadAuth, withUpload(async (req, res, id) => {
        const completed = await readJson(metadataPath(id)).catch(error => {
            if (error.code !== 'ENOENT') throw error;
            return null;
        });
        if (completed) {
            await fs.rm(uploadPath(id), {force: true});
            return res.json(completeResponse(completed));
        }
        const {received, totalChunks, ...metadata} = await readJson(uploadPath(id));
        if (received.length !== totalChunks) return res.sendStatus(409);
        // An interrupted completion can resume after the data was moved.
        const part = await fs.stat(partPath(id)).catch(error => {
            if (error.code !== 'ENOENT') throw error;
            return null;
        });
        const stat = part || await fs.stat(filePath(id));
        if (stat.size !== metadata.size) return res.sendStatus(409);
        if (part) await fs.rename(partPath(id), filePath(id));
        metadata.createdAt = Date.now();
        metadata.expiresAt = metadata.createdAt + ttl;
        await writeJson(metadataPath(id), metadata);
        await fs.rm(uploadPath(id), {force: true});
        res.json(completeResponse(metadata));
    }));

    async function getActiveFile(id) {
        if (!ID.test(id)) return null;
        const metadata = await readJson(metadataPath(id)).catch(error => {
            if (error.code !== 'ENOENT') throw error;
            return null;
        });
        return metadata && metadata.expiresAt > Date.now() ? metadata : null;
    }

    router.get('/files', adminAuth, route(async (req, res) => {
        const entries = await fs.readdir(files);
        const list = [];
        for (const entry of entries) {
            if (!entry.endsWith('.json')) continue;
            const metadata = await getActiveFile(path.basename(entry, '.json'));
            if (metadata) list.push(metadata);
        }
        res.json(list.sort((a, b) => b.createdAt - a.createdAt));
    }));

    const download = route(async (req, res, next) => {
        const metadata = await getActiveFile(req.params.id);
        if (!metadata) return res.sendStatus(404);
        res.download(filePath(metadata.id), metadata.originalName, error => {
            if (error) next(error);
        });
    });
    router.get('/files/:id', adminAuth, download);
    // A native download can stream large files using a form without putting credentials in the URL.
    router.post('/download/:id', express.urlencoded({extended: false, limit: '4kb'}), (req, res, next) => {
        if (!tokenMatches(config.adminToken, req.body?.token)) return res.sendStatus(401);
        next();
    }, download);
    router.delete('/files/:id', adminAuth, route(async (req, res) => {
        const id = req.params.id;
        if (!ID.test(id)) return res.sendStatus(404);
        if (busy.has(id)) return res.sendStatus(409);
        busy.add(id);
        try {
            if (!await getActiveFile(id)) return res.sendStatus(404);
            await fs.rm(metadataPath(id), {force: true});
            await fs.rm(filePath(id), {force: true});
            res.sendStatus(204);
        } finally {
            busy.delete(id);
        }
    }));

    router.use((req, res) => res.sendStatus(404));
    router.use((error, req, res, next) => {
        if (res.headersSent) return next(error);
        const status = error.status || ({ENOENT: 404, ENOSPC: 507}[error.code] || 500);
        if (status >= 500) console.error('Inbox request failed:', error.code || error.message);
        res.sendStatus(status);
    });
    return router;
}
