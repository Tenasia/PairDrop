const INBOX_CHUNK_BYTES = 4 * 1024 * 1024;

async function inboxRequest(path, options) {
    const response = await fetch('/api/inbox' + path, options);
    if (!response.ok) {
        const message = {
            401: 'The Inbox token was rejected.',
            404: 'The Inbox upload or file is no longer available.',
            413: 'This file exceeds the Inbox size limit.',
            507: 'The Inbox is out of space.'
        }[response.status];
        throw Object.assign(new Error(message || `Inbox request failed (${response.status}).`), {status: response.status});
    }
    return response;
}

async function uploadToInbox(files, token, onProgress, signal) {
    const totalBytes = files.reduce((total, file) => total + file.size, 0);
    let uploadedBytes = 0;
    const headers = {'X-Inbox-Token': token || ''};

    let ttlHours;
    for (const file of files) {
        const totalChunks = Math.ceil(file.size / INBOX_CHUNK_BYTES);
        const init = await inboxRequest('/init', {
            method: 'POST', signal, headers: {...headers, 'Content-Type': 'application/json'},
            body: JSON.stringify({fileName: file.name, mimeType: file.type, size: file.size, totalChunks})
        });
        const {uploadId, chunkSize, ttlHours: fileTtl} = await init.json();
        ttlHours = fileTtl;
        for (let index = 0; index < totalChunks; index++) {
            const body = file.slice(index * chunkSize, (index + 1) * chunkSize);
            for (let retry = 0; ; retry++) {
                try {
                    await inboxRequest(`/chunk/${uploadId}/${index}`, {
                        method: 'PUT', signal, headers: {...headers, 'Content-Type': 'application/octet-stream'}, body
                    });
                    break;
                } catch (error) {
                    const retryable = !error.status || error.status === 409 || error.status >= 500;
                    if (signal.aborted || !retryable || retry === 3) throw error;
                    await new Promise(resolve => setTimeout(resolve, 500 * 2 ** retry));
                }
            }
            uploadedBytes += body.size;
            onProgress(uploadedBytes / totalBytes);
        }
        await inboxRequest(`/complete/${uploadId}`, {method: 'POST', signal, headers});
    }
    onProgress(1);
    return ttlHours;
}

class DropModeUI {
    constructor(roomId, target) {
        this.roomId = roomId;
        this.target = target;
        this.members = new Map();
        this.$status = $('drop-status');
        this.$send = $('drop-send');
        this.$inbox = $('drop-inbox');
        this.$cancel = $('drop-cancel');
        this.$input = $('drop-files');
        this.$progress = $('drop-progress');
        $('drop-mode-panel').hidden = false;

        this.$send.onclick = () => this._pick(this.peerId ? 'peer' : 'inbox');
        this.$inbox.onclick = () => this._pick('inbox');
        this.$cancel.onclick = () => this.upload?.abort();
        this.$input.onchange = () => this._send([...this.$input.files]);

        Events.on('config', e => {
            this.inboxEnabled = e.detail.inboxEnabled;
            this.target ||= e.detail.dropTargetName || 'the recipient';
            this._render();
        });
        Events.on('ws-connected', () => {
            if (/^[a-z]{4,32}$/.test(this.roomId)) {
                Events.fire('join-public-room', {roomId: this.roomId, createIfInvalid: true});
            }
        });
        Events.on('peers', e => {
            if (!this._inRoom(e.detail)) return;
            this.members = new Map(e.detail.peers.map(peer => [peer.id, peer.name]));
            this._render();
        });
        Events.on('peer-joined', e => {
            if (!this._inRoom(e.detail)) return;
            this.members.set(e.detail.peer.id, e.detail.peer.name);
            this._render();
        });
        Events.on('peer-display-name-changed', e => {
            const name = this.members.get(e.detail.peerId);
            if (!name || !e.detail.displayName) return;
            this.members.set(e.detail.peerId, {...name, displayName: e.detail.displayName});
            this._render();
        });
        Events.on('peer-left', e => {
            if (!this._inRoom(e.detail)) return;
            this._peerLeft(e.detail.peerId);
        });
        Events.on('peer-disconnected', e => this._peerLeft(e.detail));
        Events.on('ws-disconnected', () => {
            this.members.clear();
            this._render();
        });
        Events.on('set-progress', e => {
            if (e.detail.peerId !== this.sendingTo) return;
            this.$progress.value = e.detail.progress;
            if (e.detail.status === 'wait') this.$status.textContent = 'Waiting for the recipient to accept…';
            if (e.detail.status === 'transfer') this.$status.textContent = 'Sending…';
        });
        Events.on('file-transfer-complete', e => {
            if (e.detail.peerId !== this.sendingTo) return;
            this.sendingTo = null;
            this.done = true;
            this._render();
        });
        Events.on('file-transfer-canceled', e => {
            if (e.detail.direction !== 'outgoing' || e.detail.peerId !== this.sendingTo) return;
            this.sendingTo = null;
            this.message = 'The recipient didn’t accept the transfer.';
            this._render();
        });

        setTimeout(() => {
            this.graceElapsed = true;
            this._render();
        }, 3000);
        this._render();
    }

    _inRoom(message) {
        return message.roomType === 'public-id' && message.roomId === this.roomId;
    }

    _peerLeft(peerId) {
        this.members.delete(peerId);
        if (peerId === this.sendingTo) {
            this.sendingTo = null;
            this.message = 'The recipient disconnected.';
        }
        this._render();
    }

    _render() {
        const target = this.target || 'the recipient';
        const matches = name => [name.displayName, name.deviceName].some(value => value?.toLowerCase() === target.toLowerCase());
        const matched = [...this.members].find(([, name]) => matches(name));
        this.peerId = matched?.[0] || (this.members.size === 1 ? this.members.keys().next().value : null);
        const peerName = this.members.get(this.peerId);
        const busy = !!(this.sendingTo || this.upload);
        const offline = this.inboxEnabled && this.graceElapsed;
        const waiting = !busy && !peerName && !offline && !this.message && !this.done;

        this.$status.classList.toggle('waiting', waiting);
        this.$send.hidden = busy || (!peerName && !offline);
        this.$inbox.hidden = busy || !peerName || !this.inboxEnabled;
        this.$cancel.hidden = !this.upload;
        this.$progress.hidden = !busy;
        this.$send.textContent = this.done ? 'Done ✓ — Send More' : peerName
            ? 'Tap to Send Photos / Videos' : 'Send to Inbox (Offline Drop)';

        if (!busy) {
            this.$status.textContent = this.message || (this.done ? 'Transfer complete.' : peerName
                ? `Connected to ${matched ? target : peerName.displayName}`
                : offline ? `${target} can pick up your files from the Inbox.`
                    : `Waiting for ${target} to open PairDrop…`);
        }
    }

    _pick(destination) {
        this.destination = destination;
        this.pickedPeerId = this.peerId;
        this.$input.value = '';
        this.$input.click();
    }

    async _send(files) {
        if (!files.length || this.upload || this.sendingTo) return;
        this.message = '';
        this.done = false;
        this.$progress.value = 0;

        if (this.destination === 'peer') {
            if (!this.members.has(this.pickedPeerId)) {
                this.message = 'The recipient disconnected. Choose Inbox to send offline.';
                return this._render();
            }
            this.sendingTo = this.pickedPeerId;
            this.$status.textContent = 'Preparing transfer…';
            this._render();
            Events.fire('files-selected', {files, to: this.sendingTo});
            return;
        }

        this.upload = new AbortController();
        NoSleepUI.acquire('inbox');
        this.$status.textContent = 'Uploading to Inbox…';
        this._render();
        try {
            const ttlHours = await uploadToInbox(files, sessionStorage.getItem('drop_upload_token'), fraction => {
                this.$progress.value = fraction;
            }, this.upload.signal);
            this.done = true;
            this.message = `Uploaded! ${this.target} can download your files in the next ${ttlHours} hours.`;
        } catch (error) {
            this.message = this.upload.signal.aborted ? 'Upload canceled.' : error.message;
        } finally {
            this.upload = null;
            NoSleepUI.release('inbox');
            this._render();
        }
    }
}

class InboxOwnerUI {
    constructor() {
        $('inbox-panel').hidden = false;
        this.$login = $('inbox-login');
        this.$input = $('inbox-token');
        this.$controls = $('inbox-controls');
        this.$status = $('inbox-status');
        this.$files = $('inbox-files');
        this.token = localStorage.getItem('inbox_admin_token');
        this.urls = [];
        this.loadId = 0;

        this.$login.onsubmit = event => {
            event.preventDefault();
            this.token = this.$input.value.trim();
            this.$input.value = '';
            this._load();
        };
        $('inbox-refresh').onclick = () => this._load();
        $('inbox-lock').onclick = () => this._lock();
        setInterval(() => this._updateExpiry(), 30000);
        if (this.token) this._load();
    }

    _request(path, options = {}) {
        return inboxRequest(path, {...options, headers: {Authorization: `Bearer ${this.token}`, ...options.headers}});
    }

    _clearFiles() {
        this.urls.forEach(url => URL.revokeObjectURL(url));
        this.urls = [];
        this.$files.replaceChildren();
    }

    _lock() {
        this.loadId++;
        this.token = null;
        localStorage.removeItem('inbox_admin_token');
        this.$login.hidden = false;
        this.$controls.hidden = true;
        this.$status.textContent = '';
        this._clearFiles();
    }

    async _load() {
        const loadId = ++this.loadId;
        this.$status.textContent = 'Loading Inbox…';
        try {
            const response = await this._request('/files');
            const files = await response.json();
            if (loadId !== this.loadId) return;
            localStorage.setItem('inbox_admin_token', this.token);
            this.$login.hidden = true;
            this.$controls.hidden = false;
            this._clearFiles();
            this.$status.textContent = files.length ? '' : 'The Inbox is empty.';
            files.forEach(file => this._showFile(file));
            this._updateExpiry();
        } catch (error) {
            if (loadId !== this.loadId) return;
            if (error.status === 401) this._lock();
            this.$status.textContent = error.message;
        }
    }

    _showFile(file) {
        const fileUrl = `/files/${file.id}`;
        const row = document.createElement('li');
        const icon = document.createElement('span');
        icon.className = 'inbox-preview';
        icon.textContent = file.mimeType.startsWith('video/') ? '▶' : '↓';
        icon.setAttribute('aria-hidden', 'true');

        const info = document.createElement('div');
        const name = document.createElement('strong');
        name.textContent = file.originalName;
        const size = document.createElement('div');
        size.textContent = formatFileSize(file.size);
        const expiry = document.createElement('small');
        expiry.dataset.expiresAt = file.expiresAt;
        info.append(name, size, expiry);
        if (file.senderNote) {
            const note = document.createElement('div');
            note.textContent = file.senderNote;
            info.append(note);
        }

        const actions = document.createElement('div');
        actions.className = 'row wrap inbox-actions';
        const button = (label, click) => {
            const el = document.createElement('button');
            el.className = 'btn btn-small btn-grey btn-rounded';
            el.textContent = label;
            el.onclick = click;
            actions.append(el);
            return el;
        };
        button('Download', () => {
            const form = document.createElement('form');
            const credential = document.createElement('input');
            credential.type = 'hidden';
            credential.name = 'token';
            credential.value = this.token;
            form.method = 'post';
            form.action = `/api/inbox/download/${file.id}`;
            form.hidden = true;
            form.append(credential);
            document.body.append(form);
            form.submit();
            form.remove();
        });
        const isMedia = /^(image|video)\//.test(file.mimeType);
        if (isMedia && file.size <= 150 * 1024 * 1024 && (window.iOS || window.android) && navigator.share && navigator.canShare) {
            let shareFile;
            const share = button('Save to Photos', async () => {
                if (shareFile) {
                    try {
                        await navigator.share({files: [shareFile]});
                    } catch (error) {
                        if (error.name !== 'AbortError') this.$status.textContent = error.message;
                    }
                    return;
                }
                share.disabled = true;
                share.textContent = 'Preparing…';
                try {
                    const blob = await (await this._request(fileUrl)).blob();
                    shareFile = new File([blob], file.originalName, {type: file.mimeType});
                    if (!navigator.canShare({files: [shareFile]})) {
                        shareFile = null;
                        share.hidden = true;
                        throw new Error('This file is too large or its format is unavailable for sharing. Use Download to save it.');
                    }
                    share.textContent = 'Tap to Save to Photos';
                } catch (error) {
                    share.textContent = 'Save to Photos';
                    this.$status.textContent = error.message;
                } finally {
                    share.disabled = false;
                }
            });
        }
        button('Delete', async () => {
            if (!window.confirm(`Delete ${file.originalName}?`)) return;
            try {
                await this._request(fileUrl, {method: 'DELETE'});
                row.remove();
                if (!this.$files.children.length) this.$status.textContent = 'The Inbox is empty.';
            } catch (error) {
                this.$status.textContent = error.message;
            }
        });
        row.append(icon, info, actions);
        this.$files.append(row);

        if (file.mimeType.startsWith('image/') && file.size <= 5 * 1024 * 1024) {
            this._request(fileUrl).then(response => response.blob()).then(blob => {
                if (!row.isConnected) return;
                const image = document.createElement('img');
                image.className = 'inbox-preview';
                image.alt = '';
                image.src = URL.createObjectURL(blob);
                this.urls.push(image.src);
                icon.replaceWith(image);
            }).catch(() => {});
        }
    }

    _updateExpiry() {
        this.$files.querySelectorAll('[data-expires-at]').forEach(el => {
            const minutes = Math.ceil((Number(el.dataset.expiresAt) - Date.now()) / 60000);
            el.textContent = minutes <= 0 ? 'Expired' : minutes < 60
                ? `Expires in ${minutes} min` : `Expires in ${Math.floor(minutes / 60)}h ${minutes % 60}m`;
        });
    }
}
