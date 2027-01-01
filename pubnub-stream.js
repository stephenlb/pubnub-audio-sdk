const PubNub = (setup) => {
    for (let key of Object.keys(setup)) PubNub[key] = setup[key];
};

(async ()=>{
'use strict';

const defaultSubkey  = 'demo';
const defaultPubkey  = 'demo';
const defaultChannel = 'pubnub';
const defaultOrigin  = 'ps.pndsn.com';
const defaultUUID    = `uuid-${+new Date()}`;
const MIN_RETRY      = 1000;    // ms before the first reconnect
const MAX_RETRY      = 30000;   // ms, longest wait between reconnects

const subscribe = PubNub.subscribe = (setup={}) => {
    let subkey     = setup.subkey     || PubNub.subscribeKey || defaultSubkey;
    let channel    = setup.channel    || PubNub.channel      || defaultChannel;
    let origin     = setup.origin     || PubNub.origin       || defaultOrigin;
    let messages   = setup.messages   || PubNub.messages     || (a => a);
    let filter     = setup.filter     || PubNub.filter       || '';
    let authkey    = setup.authkey    || PubNub.authKey      || '';
    let timetoken  = setup.timetoken  || '0';
    let filterExp  = `${filter?'&filter-expr=':''}${encodeURIComponent(filter)}`;
    let params     = `auth=${authkey}${filterExp}`;
    let decoder    = new TextDecoder();
    let buffer     = '';
    let reader     = null;
    let retry      = MIN_RETRY;
    let subscribed = true;
    let controller = new AbortController();
    let signal     = controller.signal;

    // Messages waiting to be read, and the consumer waiting for one (if any)
    let queue  = [];
    let waiter = null;

    // Prepare Channel List
    if (!PubNub.channels) PubNub.channels = [];
    if (PubNub.channels.indexOf(channel) == -1) {
        PubNub.channels.push(channel);
        PubNub.channels.sort();

        // Reset stream for changing subscriptions
        if (PubNub.subscription) {
            PubNub.subscription.unsubscribe();
            PubNub.subscription = null;
        }
    }
    else {
        // Already subscribed to this channel
        return PubNub.subscription;
    }

    // Every message goes to the callback and into the queue, in order
    function deliver(m) {
        messages(m);
        if (waiter) {
            const resolve = waiter;
            waiter = null;
            resolve(m);
        }
        else {
            queue.push(m);
        }
    }

    // Start Stream
    startStream();

    async function startStream() {
        const channels = PubNub.channels.join(',');
        const uri = `https://${origin}/stream/${subkey}/${channels}/0/${timetoken}`;
        buffer = '';

        try {
            const response = await fetch(`${uri}?${params}`, { signal });
            if (!response.ok) throw new Error(`stream HTTP ${response.status}`);
            reader = response.body.getReader();
        }
        catch (e) {
            if (!subscribed) return;           // stopped on purpose
            console.warn(`${e.message || e}; retrying in ${retry} ms`);
            return continueStream();
        }

        readStream();
    }

    // Reconnect with exponential backoff
    function continueStream() {
        if (!subscribed) return;
        const delay = retry;
        retry = Math.min(retry * 2, MAX_RETRY);
        setTimeout(() => startStream(), delay);
    }

    async function readStream() {
        let chunk;
        try {
            chunk = await reader.read();
        }
        catch (e) {
            if (!subscribed) return;           // stopped on purpose
            console.warn('stream read failed:', e.message || e);
            return continueStream();
        }

        if (chunk.done) return continueStream();   // server closed the connection

        retry = MIN_RETRY;                         // working again, reset the backoff
        buffer += decoder.decode(chunk.value, { stream: true });

        const lines = buffer.split('\n');
        buffer = '';
        for (let i = 0; i < lines.length; i++) {
            if (!lines[i].trim()) continue;
            let json;
            try {
                json = JSON.parse(lines[i]);
            }
            catch (e) {
                // Unfinished JSON: keep it and the rest until more data arrives
                buffer = lines.slice(i).join('\n');
                break;
            }
            if (json[1]) setup.timetoken = timetoken = json[1];
            json[0].forEach(deliver);
        }

        if (subscribed) readStream();
    }

    // Subscription Structure
    async function* subscription() {
        while (subscribed) {
            if (queue.length) {
                yield queue.shift();
                continue;
            }
            const m = await new Promise(resolve => waiter = resolve);
            if (m === null || !subscribed) break;   // unsubscribed while waiting
            yield m;
        }
    }

    subscription.messages    = receiver => messages = setup.messages = receiver;
    subscription.unsubscribe = () => {
        subscribed = false;
        controller.abort();
        if (waiter) {                                // wake a waiting consumer so its loop ends
            const resolve = waiter;
            waiter = null;
            resolve(null);
        }
    };

    return (PubNub.subscription = subscription);
};

const publish = PubNub.publish = async (setup={}) => {
    let pubkey    = setup.pubkey     || PubNub.publishKey   || defaultPubkey;
    let subkey    = setup.subkey     || PubNub.subscribeKey || defaultSubkey;
    let channel   = setup.channel    || PubNub.channel      || defaultChannel;
    let uuid      = setup.uuid       || PubNub.uuid         || defaultUUID;
    let origin    = setup.origin     || PubNub.origin       || defaultOrigin;
    let authkey   = setup.authkey    || PubNub.authKey      || '';
    let message   = setup.message    || 'missing-message';
    let metadata  = setup.metadata   || PubNub.metadata     || {};
    let uri       = `https://${origin}/publish/${pubkey}/${subkey}/0/${channel}/0`;
    let params    = `auth=${authkey}&meta=${encodeURIComponent(JSON.stringify(metadata))}`;
    let payload   = { method: 'POST', body: JSON.stringify(message) };

    try {
        const res = await fetch(`${uri}?${params}`, payload);
        if (!res.ok) console.warn('publish failed:', res.status, await res.text());
        return res;
    }
    catch (e) {
        console.warn('publish error:', e);
        return false;
    }
};

})();
