import { randomUUID } from 'node:crypto';
import {
	BroadcastChannel,
	getEnvironmentData,
	isMainThread,
	setEnvironmentData,
} from 'node:worker_threads';
import { observeDependencies } from './feed.js';
import { connectIpc } from './ipc.js';

const registrationKey = Symbol.for('node-watcher-hook.register');
const workerChannelKey = 'node-watcher-hook.worker-channel';

type WorkerChannelConfig = {
	name: string;
	hasWorkers: Int32Array;
};

const globalState = globalThis as Record<symbol, boolean | undefined>;

if (!globalState[registrationKey]) {
	if (isMainThread) {
		const parent = connectIpc();
		if (parent) {
			globalState[registrationKey] = true;
			const hasWorkers = new Int32Array(new SharedArrayBuffer(4));
			const channelName = `node-watcher-hook:${process.pid}:${randomUUID()}`;
			setEnvironmentData(workerChannelKey, {
				name: channelName,
				hasWorkers,
			} satisfies WorkerChannelConfig);

			// Workers inherit preload flags; forward their events through one main-thread writer.
			const channel = new BroadcastChannel(channelName);
			let drained = false;
			channel.addEventListener('message', (event) => {
				drained = false;
				parent.send((event as MessageEvent).data);
			});
			channel.unref();

			process.on('beforeExit', () => {
				if (Atomics.load(hasWorkers, 0) === 1 && !drained) {
					drained = true;
					setImmediate(() => {});
				}
			});

			observeDependencies(event => parent.send({
				type: 'dependency',
				...event,
			}));
		}
	} else {
		const config = getEnvironmentData(workerChannelKey) as WorkerChannelConfig | undefined;
		if (config) {
			globalState[registrationKey] = true;
			Atomics.store(config.hasWorkers, 0, 1);
			const channel = new BroadcastChannel(config.name);
			channel.unref();
			observeDependencies(event => channel.postMessage({
				type: 'dependency',
				...event,
			}));
		}
	}
}
