import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { describe, expect, test } from 'manten';
import {
	createIpc,
	readFrames,
	type IpcMessage,
} from '../src/ipc.ts';

const ipcUrl = pathToFileURL(path.resolve('src/ipc.ts')).toString();
const childTimeout = 30_000;

const spawnChild = (
	script: string,
	timeout = childTimeout,
) => {
	const ipc = createIpc({
		stdio: [
			'ignore',
			'ignore',
			'inherit',
		],
	});
	const child = spawn(
		process.execPath,
		[
			'--input-type=module',
			'--eval',
			script,
		],
		{
			stdio: ipc.stdio,
			env: {
				...process.env,
				...ipc.env,
			},
			// A deadlock fails the test instead of hanging the suite
			timeout,
			killSignal: 'SIGKILL',
		},
	);
	return {
		ipc,
		child,
		exit: once(child, 'exit') as Promise<[number | null, NodeJS.Signals | null]>,
	};
};

const collect = async <Value>(
	iterable: AsyncIterable<Value>,
) => {
	const values: Value[] = [];
	for await (const value of iterable) {
		values.push(value);
	}
	return values;
};

const encodeFrame = (
	message: unknown,
) => {
	const messageBuffer = Buffer.from(JSON.stringify(message));
	const lengthBuffer = Buffer.allocUnsafe(4);
	lengthBuffer.writeUInt32BE(messageBuffer.length, 0);
	return Buffer.concat([lengthBuffer, messageBuffer]);
};

const header = (
	length: number,
) => {
	const buffer = Buffer.allocUnsafe(4);
	buffer.writeUInt32BE(length, 0);
	return buffer;
};

// A source with no write capability proves readFrames never writes back
const fromChunks = async function* fromChunks(
	chunks: Iterable<Buffer>,
) {
	for (const chunk of chunks) {
		yield chunk;
	}
};

const fragment = (
	buffer: Buffer,
	size: number,
) => {
	const chunks: Buffer[] = [];
	for (let offset = 0; offset < buffer.length; offset += size) {
		chunks.push(buffer.subarray(offset, offset + size));
	}
	return chunks;
};

const rejection = async (
	promise: Promise<unknown>,
) => {
	try {
		await promise;
	} catch (error) {
		return error as Error;
	}
	throw new Error('Expected rejection');
};

// Mirrors the payload generator in the child scripts below
const payloadFor = (
	worker: number,
	index: number,
	size: number,
) => `${worker}:${index}:`.padEnd(size, String.fromCodePoint(65 + (((worker * 31) + index) % 26)));

const assertExitedCleanly = async (
	exit: Promise<[number | null, NodeJS.Signals | null]>,
) => {
	const [code, signal] = await exit;
	expect({
		code,
		signal,
	}).toStrictEqual({
		code: 0,
		signal: null,
	});
};

const formatRate = (
	count: number,
	bytes: number,
	elapsed: number,
) => `${count} messages, ${(bytes / 1024 / 1024).toFixed(1)} MiB in ${elapsed.toFixed(0)} ms (${Math.round(count / (elapsed / 1000))} msg/s, ${(bytes / 1024 / 1024 / (elapsed / 1000)).toFixed(1)} MiB/s)`;

await describe('ipc integrity', async () => {
	await test('one writer forwards every concurrent worker payload intact', async () => {
		const workers = 8;
		const messagesPerWorker = 500;
		const payloadSize = 4096;
		const { ipc, child, exit } = spawnChild(`
			import { Worker } from 'node:worker_threads';
			import { connectIpc } from ${JSON.stringify(ipcUrl)};
			const parent = connectIpc();
			const workerSource = ${JSON.stringify(`
				import { parentPort, workerData } from 'node:worker_threads';
				const payloadFor = ${payloadFor.toString()};
				for (let index = 0; index < ${messagesPerWorker}; index += 1) {
					parentPort.postMessage({ type: 'payload', worker: workerData, index, data: payloadFor(workerData, index, ${payloadSize}) });
				}
			`)};
			const exits = [];
			for (let worker = 0; worker < ${workers}; worker += 1) {
				const instance = new Worker(workerSource, { eval: true, type: 'module', workerData: worker });
				instance.on('message', parent.send);
				exits.push(new Promise((resolve, reject) => {
					instance.on('error', reject);
					instance.on('exit', resolve);
				}));
			}
			await Promise.all(exits);
		`);

		const start = performance.now();
		const messages = await collect(ipc.read(child));
		const elapsed = performance.now() - start;
		await assertExitedCleanly(exit);

		const seen = new Set<string>();
		let corrupted = 0;
		let bytes = 0;
		for (const message of messages) {
			const { worker, index, data } = message as IpcMessage & {
				worker: number;
				index: number;
				data: string;
			};
			seen.add(`${worker}:${index}`);
			bytes += data.length;
			if (data !== payloadFor(worker, index, payloadSize)) {
				corrupted += 1;
			}
		}

		console.log(`    throughput (8 workers): ${formatRate(messages.length, bytes, elapsed)}`);
		expect({
			received: messages.length,
			unique: seen.size,
			corrupted,
		}).toStrictEqual({
			received: workers * messagesPerWorker,
			unique: workers * messagesPerWorker,
			corrupted: 0,
		});
	}, 60_000);

	await test('single writer small-message throughput', async () => {
		const count = 20_000;
		const { ipc, child, exit } = spawnChild(`
			import { connectIpc } from ${JSON.stringify(ipcUrl)};
			const parent = connectIpc();
			for (let index = 0; index < ${count}; index += 1) {
				parent.send({ type: 'dependency', path: '/tmp/dependency-' + index + '.js' });
			}
		`);
		const start = performance.now();
		const messages = await collect(ipc.read(child));
		const elapsed = performance.now() - start;
		await assertExitedCleanly(exit);

		const bytes = messages.reduce(
			(total, message) => total + JSON.stringify(message).length + 4,
			0,
		);
		console.log(`    throughput (1 writer): ${formatRate(messages.length, bytes, elapsed)}`);
		expect(messages.map(message => message.path)).toStrictEqual(
			Array.from({ length: count }, (_, index) => `/tmp/dependency-${index}.js`),
		);
	}, 60_000);

	await test('delayed reader and slow consumer receive every message', async () => {
		const count = 20_000;
		const { ipc, child, exit } = spawnChild(`
			import { connectIpc } from ${JSON.stringify(ipcUrl)};
			const parent = connectIpc();
			for (let index = 0; index < ${count}; index += 1) {
				parent.send({ type: 'tick', index });
			}
		`);

		// The child starts sending before the parent reads anything
		await delay(600);
		const indexes: unknown[] = [];
		for await (const message of ipc.read(child)) {
			indexes.push(message.index);
			if (indexes.length <= 20) {
				await delay(5);
			}
		}
		await assertExitedCleanly(exit);

		expect(indexes).toStrictEqual(Array.from({ length: count }, (_, index) => index));
	});

	await test('short writes and EAGAIN keep frames intact', async () => {
		const { ipc, child, exit } = spawnChild(`
			import fs from 'node:fs';
			import { connectIpc } from ${JSON.stringify(ipcUrl)};

			const { writeSync } = fs;
			let calls = 0;
			fs.writeSync = (fd, buffer, offset = 0, length = buffer.length - offset, ...rest) => {
				calls += 1;
				if (calls % 5 === 1) {
					throw Object.assign(new Error('EAGAIN: resource temporarily unavailable'), { code: 'EAGAIN' });
				}
				return writeSync(fd, buffer, offset, Math.min(length, 7), ...rest);
			};

			const parent = connectIpc();
			for (let index = 0; index < 50; index += 1) {
				parent.send({ type: 'payload', worker: 0, index, data: (${payloadFor.toString()})(0, index, 200) });
			}
		`);
		const messages = await collect(ipc.read(child));
		await assertExitedCleanly(exit);

		expect(messages).toStrictEqual(Array.from({ length: 50 }, (_, index) => ({
			type: 'payload',
			worker: 0,
			index,
			data: payloadFor(0, index, 200),
		})));
	});

	await test('a temporary zero-byte write is retried', async () => {
		const { ipc, child, exit } = spawnChild(`
			import fs from 'node:fs';
			import { connectIpc } from ${JSON.stringify(ipcUrl)};

			const { writeSync } = fs;
			let stalls = 3;
			fs.writeSync = (...args) => {
				if (stalls > 0) {
					stalls -= 1;
					return 0;
				}
				return writeSync(...args);
			};
			connectIpc().send({ type: 'first' });
			fs.writeSync = writeSync;
			connectIpc().send({ type: 'second' });
		`);
		expect(await collect(ipc.read(child))).toStrictEqual([
			{ type: 'first' },
			{ type: 'second' },
		]);
		await assertExitedCleanly(exit);
	});

	await test('a write that never makes progress fails the send instead of hanging', async () => {
		const { ipc, child, exit } = spawnChild(`
			import fs from 'node:fs';
			import { connectIpc } from ${JSON.stringify(ipcUrl)};

			const { writeSync } = fs;
			fs.writeSync = () => 0;
			const parent = connectIpc();
			const start = performance.now();
			parent.send({ type: 'stuck' });
			fs.writeSync = writeSync;
			parent.send({ type: 'after' });
			connectIpc().send({ type: 'reconnected' });
			if (performance.now() - start > 2000) {
				process.exitCode = 1;
			}
		`);
		expect(await collect(ipc.read(child))).toStrictEqual([{ type: 'reconnected' }]);
		await assertExitedCleanly(exit);
	});

	await test('return before the first next releases the child', async () => {
		const { ipc, child, exit } = spawnChild(`
			import { connectIpc } from ${JSON.stringify(ipcUrl)};
			const parent = connectIpc();
			for (let index = 0; index < 1000; index += 1) {
				parent.send({ type: 'tick', index, data: 'x'.repeat(4096) });
			}
		`);
		const iterator = ipc.read(child);
		await iterator.return(undefined);
		await assertExitedCleanly(exit);
	});

	await test('child exits immediately after its last frame', async () => {
		const runs = 100;
		const concurrency = 10;
		const failures: string[] = [];
		const runOnce = async () => {
			const { ipc, child, exit } = spawnChild(`
				import { connectIpc } from ${JSON.stringify(ipcUrl)};
				const parent = connectIpc();
				parent.send({ type: 'first' });
				parent.send({ type: 'last' });
				process.exit(0);
			`);
			try {
				const messages = await collect(ipc.read(child));
				const types = messages.map(message => message.type).join(',');
				if (types !== 'first,last') {
					failures.push(types);
				}
			} catch (error) {
				failures.push((error as Error).message);
			}
			await assertExitedCleanly(exit);
		};

		for (let batch = 0; batch < runs; batch += concurrency) {
			await Promise.all(Array.from({ length: concurrency }, runOnce));
		}
		expect(failures).toStrictEqual([]);
	}, 120_000);

	await test('early return closes the channel so the child does not block', async () => {
		const { ipc, child, exit } = spawnChild(`
			import { connectIpc } from ${JSON.stringify(ipcUrl)};
			const parent = connectIpc();
			for (let index = 0; index < 1000; index += 1) {
				parent.send({ type: 'tick', index, data: 'x'.repeat(4096) });
			}
		`);
		const iterator = ipc.read(child)[Symbol.asyncIterator]();
		const first = await iterator.next();
		expect(first.value?.index).toBe(0);
		await iterator.return(undefined);
		await assertExitedCleanly(exit);
	});

	await test('abort rejects a pending read and releases the child', async () => {
		const { ipc, child, exit } = spawnChild(`
			import { setTimeout } from 'node:timers/promises';
			import { connectIpc } from ${JSON.stringify(ipcUrl)};
			const parent = connectIpc();
			parent.send({ type: 'first' });
			await setTimeout(300);
			for (let index = 0; index < 1000; index += 1) {
				parent.send({ type: 'tick', index });
			}
		`);
		const controller = new AbortController();
		const iterator = ipc.read(child, { signal: controller.signal })[Symbol.asyncIterator]();
		const first = await iterator.next();
		expect(first.value).toStrictEqual({ type: 'first' });

		const pending = iterator.next();
		const reason = new Error('stop reading');
		controller.abort(reason);
		expect(await rejection(pending)).toBe(reason);
		await assertExitedCleanly(exit);
	});

	await test('reading the same child twice is rejected', async () => {
		const { ipc, child, exit } = spawnChild('');
		const messages = ipc.read(child);
		expect(() => ipc.read(child)).toThrow('already');
		expect(await collect(messages)).toStrictEqual([]);
		await assertExitedCleanly(exit);
	});

	await test('unserializable and oversized messages are dropped without taking the channel', async () => {
		const { ipc, child, exit } = spawnChild(`
			import { connectIpc } from ${JSON.stringify(ipcUrl)};
			const parent = connectIpc();
			const circular = { type: 'circular' };
			circular.self = circular;
			parent.send(undefined);
			parent.send(circular);
			parent.send({ type: 'huge', data: 'x'.repeat(17 * 1024 * 1024) });
			parent.send({ type: 'after' });
		`);
		expect(await collect(ipc.read(child))).toStrictEqual([{ type: 'after' }]);
		await assertExitedCleanly(exit);
	});
});

await describe('readFrames parser', async () => {
	await test('parses 1-byte fragments without writing to the source', async () => {
		const messages = Array.from({ length: 200 }, (_, index) => ({
			type: 'tick',
			index,
		}));
		const stream = Buffer.concat(messages.map(encodeFrame));
		expect(await collect(readFrames(fromChunks(fragment(stream, 1))))).toStrictEqual(messages);
	});

	await test('parses a large frame from many small chunks in linear time', async () => {
		const message = {
			type: 'large',
			data: 'z'.repeat(8 * 1024 * 1024),
		};
		const start = performance.now();
		const [parsed] = await collect(readFrames(fromChunks(fragment(encodeFrame(message), 64))));
		console.log(`    8 MiB frame from 64-byte chunks: ${(performance.now() - start).toFixed(0)} ms`);
		expect(parsed).toStrictEqual(message);
	});

	await test('rejects an empty frame', async () => {
		const error = await rejection(collect(readFrames(fromChunks([header(0)]))));
		expect(error.message).toMatch('empty frame');
	});

	await test('rejects a frame over the length limit', async () => {
		const error = await rejection(collect(readFrames(fromChunks([header(16 * 1024 * 1024 + 1)]))));
		expect(error.message).toMatch('exceeds');
	});

	await test('rejects a truncated header', async () => {
		const error = await rejection(collect(readFrames(fromChunks([header(10).subarray(0, 3)]))));
		expect(error.message).toMatch('truncated');
	});

	await test('rejects a truncated payload after yielding complete frames', async () => {
		const complete = encodeFrame({ type: 'complete' });
		const partial = encodeFrame({ type: 'partial' });
		const values: unknown[] = [];
		const frames = readFrames(fromChunks([complete, partial.subarray(0, -2)]));
		const error = await rejection((async () => {
			for await (const value of frames) {
				values.push(value);
			}
		})());
		expect(values).toStrictEqual([{ type: 'complete' }]);
		expect(error.message).toMatch('truncated');
	});

	await test('rejects a frame that is not JSON', async () => {
		const payload = Buffer.from('{not json');
		const frames = readFrames(fromChunks([header(payload.length), payload]));
		const error = await rejection(collect(frames));
		expect(error.message).toMatch('JSON');
	});
});
