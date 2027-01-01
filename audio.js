(async()=>{
'use strict';

// One MediaRecorder, one continuous stream. No swapping, no stop/start gaps.
const timeslice        = 100;   // Milliseconds per recorder chunk
const headerInterval   = 2000;  // Resend the WebM header this often so late joiners can start
const audioConstraints = { echoCancellation: true };
const mimeType         = MediaRecorder.isTypeSupported('audio/webm;codecs=opus')
                       ? 'audio/webm;codecs=opus'
                       : 'audio/webm';

// ---------- Send ----------
// Messages are cut at Cluster boundaries, so every message after the header starts
// with a complete Cluster. A late joiner can begin decoding at any message.
const CLUSTER_ID = [0x1F, 0x43, 0xB6, 0x75];
const TIMECODE   = 0xE7;   // First child of every Cluster

// Length of an EBML variable-size integer from its first byte (0 = invalid)
const vintLength = first => {
    for (let len = 1; len <= 8; len++) if (first & (0x80 >> (len - 1))) return len;
    return 0;
};

// Find the next valid Cluster start at or after `from`, or -1 if none yet
const findCluster = (b, from) => {
    for (let i = from; i + 5 < b.length; i++) {
        if (!CLUSTER_ID.every((x, k) => b[i + k] === x)) continue;
        const len = vintLength(b[i + 4]);
        if (!len) continue;
        const next = i + 4 + len;
        if (next >= b.length) return -1;      // Need more data to confirm
        if (b[next] === TIMECODE) return i;   // Real Cluster, not a coincidental match
    }
    return -1;
};

const concat = (a, b) => {
    const out = new Uint8Array(a.length + b.length);
    out.set(a, 0);
    out.set(b, a.length);
    return out;
};

const toDataURL = bytes => new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload  = () => resolve(reader.result);
    reader.onerror = reject;
    reader.readAsDataURL(new Blob([bytes], { type: 'audio/webm' }));
});

const audioCapture = window.audioCapture = data => {
    navigator.mediaDevices
    .getUserMedia({ audio: audioConstraints, video: false })
    .then(stream => {
        const recorder = new MediaRecorder(stream, { mimeType });

        let pending    = new Uint8Array(0);  // Bytes not yet sent
        let header     = null;               // Header bytes (EBML + Segment + Tracks)
        let chain      = Promise.resolve();  // Keeps messages in order

        recorder.addEventListener('dataavailable', e => {
            if (e.data.size <= 0) return;
            chain = chain.then(async () => {
                pending = concat(pending, new Uint8Array(await e.data.arrayBuffer()));

                if (!header) {
                    const start = findCluster(pending, 0);
                    if (start < 0) return;            // Wait until the first Cluster appears
                    header = pending.slice(0, start);
                    pending = pending.slice(start);
                    await toDataURL(header).then(d => data(d));
                    setInterval(() => toDataURL(header).then(d => data(d)), headerInterval);
                }

                // Send every complete Cluster; keep the newest one until the next starts
                let next;
                while ((next = findCluster(pending, 4)) >= 0) {
                    const message = pending.slice(0, next);
                    pending = pending.slice(next);
                    data(await toDataURL(message));
                }
            });
        });

        recorder.start(timeslice);
    })
    .catch(e => console.error('microphone error:', e));
};

// ---------- Receive ----------
// All messages feed one MediaSource in order, so playback is continuous.
let mediaSource   = null;
let sourceBuffer  = null;
let audioElement  = null;
const queue       = [];
let started       = false;   // True once a header has been accepted

const isWebmHeader = buf => {
    const b = new Uint8Array(buf, 0, 4);
    return b[0] === 0x1A && b[1] === 0x45 && b[2] === 0xDF && b[3] === 0xA3;
};

const pump = () => {
    if (!sourceBuffer || sourceBuffer.updating || !queue.length) return;

    // Live edge: if we fall behind (or just joined mid-stream), jump forward
    const ranges = sourceBuffer.buffered;
    if (ranges.length) {
        const end = ranges.end(ranges.length - 1);
        if (end - audioElement.currentTime > 1.0) audioElement.currentTime = end - 0.2;
    }

    sourceBuffer.appendBuffer(queue.shift());
};

const initPlayer = () => {
    mediaSource  = new MediaSource();
    audioElement = new Audio(URL.createObjectURL(mediaSource));
    audioElement.autoplay = true;

    mediaSource.addEventListener('sourceopen', () => {
        sourceBuffer = mediaSource.addSourceBuffer(mimeType);
        sourceBuffer.addEventListener('updateend', pump);
        pump();
    });
};

// Call this from a click handler so the browser allows audio to play
audioCapture.unlock = () => {
    if (!mediaSource) initPlayer();
    audioElement.play().catch(e => console.warn('playback blocked:', e));
};

// Call this when switching channels: drop clips from the old channel
audioCapture.reset = () => {
    started = false;
    queue.length = 0;
};

audioCapture.play = async (audioData) => {
    const buffer = await (await fetch(audioData)).arrayBuffer();

    // Drop everything until a header arrives; the next header resend starts playback
    if (!started) {
        if (!isWebmHeader(buffer)) return;
        started = true;
    }

    if (!mediaSource) initPlayer();
    queue.push(buffer);
    pump();
};

})();
