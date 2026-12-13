import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import { PassThrough } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import {
	describe, expect, onTestFinish, test,
} from 'manten';
import { createFixture } from 'fs-fixture';
import {
	connectIpc,
	createIpc,
	readDependencies,
	readFrames,
} from '../src/ipc.ts';
import { createFileWatcher, type WatchEvent } from '../src/watcher.ts';
import './ipc-integrity.ts';

type Disposable = {
	[Symbol.asyncDispose]?: () => Promise<void>;
	[Symbol.dispose]?: () => void;
};

// Equivalent to `await using` (unsupported syntax on Node 22). manten runs
// onTestFinish callbacks in registration order, so each callback disposes
// the most recently registered resource to keep reverse-order disposal
// (e.g. close a watcher before removing its fixture directory).
// Tests in this file run sequentially, so the stack only holds the
// current test's resources.
const disposeStack: Disposable[] = [];
const disposeAfterTest = <Resource extends Disposable>(
	resource: Resource,
) => {
	disposeStack.push(resource);
	onTestFinish(async () => {
		const next = disposeStack.pop()!;
		const asyncDispose = next[Symbol.asyncDispose];
		if (asyncDispose) {
			await asyncDispose.call(next);
		} else {
			next[Symbol.dispose]?.call(next);
		}
	});
	return resource;
};

const waitForResult = async <Value>(
	promise: Promise<Value>,
	timeout = 3000,
) => Promise.race([
	promise,
	delay(timeout).then(() => {
		throw new Error('Timed out waiting for event');
	}),
]);

const waitForBatch = async (
	iterator: AsyncIterator<WatchEvent[]>,
	timeout?: number,
) => {
	const result = await waitForResult(iterator.next(), timeout);
	if (result.done) {
		throw new Error('Watcher closed before reporting an event');
	}

	return result.value;
};

const waitForEvent = async (
	iterator: AsyncIterator<WatchEvent[]>,
	matches: (event: WatchEvent) => boolean,
	timeout = 3000,
) => {
	const start = performance.now();
	while (performance.now() - start < timeout) {
		const batch = await waitForBatch(iterator, timeout - (performance.now() - start));
		const event = batch.find(matches);
		if (event) {
			return event;
		}
	}

	throw new Error('Timed out waiting for matching event');
};

const encodeFrame = (
	message: unknown,
) => {
	const messageBuffer = Buffer.from(JSON.stringify(message));
	const lengthBuffer = Buffer.allocUnsafe(4);
	lengthBuffer.writeUInt32BE(messageBuffer.length, 0);
	return Buffer.concat([lengthBuffer, messageBuffer]);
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

const readStreamText = async (
	stream: AsyncIterable<Buffer | string>,
) => {
	const chunks: Buffer[] = [];
	for await (const chunk of stream) {
		chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
	}
	return Buffer.concat(chunks).toString('utf8');
};

const sourceIpcUrl = pathToFileURL(path.resolve('src/ipc.ts')).toString();
const sourceRegisterUrl = `data:text/javascript,${encodeURIComponent(`
import { observeDependencies } from ${JSON.stringify(pathToFileURL(path.resolve('src/feed.ts')).toString())};
import { connectIpc } from ${JSON.stringify(sourceIpcUrl)};
const parent = connectIpc();
if (parent) observeDependencies(event => parent.send({ type: 'dependency', ...event }));
`)}`;

await describe('file watcher', async () => {
	await test('watches a listed file and survives atomic saves', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('entry.js');

		watcher.add(filePath);
		expect(watcher.stats().files).toBe(1);
		expect(watcher.stats().directories).toBe(1);

		fs.appendFileSync(filePath, '// change\n');
		const changeEvent = await waitForEvent(iterator, event => event.path === filePath);
		expect(changeEvent.listed).toBe(true);
		expect(changeEvent.realPath).toBe(fs.realpathSync.native(filePath));

		fs.writeFileSync(`${filePath}.tmp`, 'export const value = 2;\n');
		fs.renameSync(`${filePath}.tmp`, filePath);
		const atomicSaveEvent = await waitForEvent(iterator, event => event.path === filePath);
		expect(atomicSaveEvent.type).toBe('change');
		expect(atomicSaveEvent.listed).toBe(true);
		expect(atomicSaveEvent.realPath).toBe(fs.realpathSync.native(filePath));

		fs.appendFileSync(filePath, '// after atomic save\n');
		const postAtomicEvent = await waitForEvent(iterator, event => event.path === filePath);
		expect(postAtomicEvent.listed).toBe(true);
		expect(postAtomicEvent.realPath).toBe(fs.realpathSync.native(filePath));
	});

	await test('detects delete and recreate of a listed file', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('entry.js');
		const fileRealPath = fs.realpathSync.native(filePath);

		watcher.add(filePath);
		fs.rmSync(filePath);
		const deleteEvent = await waitForEvent(iterator, event => event.type === 'delete');
		expect(deleteEvent).toStrictEqual({
			path: filePath,
			realPath: fileRealPath,
			type: 'delete',
			listed: true,
		});

		fs.writeFileSync(filePath, 'export const value = 2;\n');
		const createEvent = await waitForEvent(iterator, event => event.type === 'create');
		expect(createEvent).toStrictEqual({
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'create',
			listed: true,
		});
	});

	await test('reports delete + recreate within one batch as a change', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 200 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('entry.js');

		watcher.add(filePath);
		fs.rmSync(filePath);
		await delay(50);
		fs.writeFileSync(filePath, 'export const value = 2;\n');

		const batch = await waitForBatch(iterator);
		expect(batch).toStrictEqual([{
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'change',
			listed: true,
		}]);
	});

	await test('reports unlisted creates from watched directories', async () => {
		const fixture = disposeAfterTest(await createFixture());
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();

		watcher.watchDirectory(fixture.path);
		const filePath = fixture.getPath('new.js');
		fs.writeFileSync(filePath, 'export const value = 1;\n');

		expect(await waitForEvent(iterator, event => event.path === filePath)).toStrictEqual({
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'create',
			listed: false,
		});
	});

	await test('reports unlisted creates using the watched directory spelling', async () => {
		// The directory may be spelled differently from its real path
		// (symlinks, or Windows 8.3 short names like RUNNER~1)
		const fixture = disposeAfterTest(await createFixture({
			'real/.keep': '',
		}));
		const linkPath = fixture.getPath('link');
		fs.symlinkSync(fixture.getPath('real'), linkPath, 'junction');
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();

		watcher.watchDirectory(linkPath);
		const filePath = path.join(linkPath, 'new.js');
		fs.writeFileSync(filePath, 'export const value = 1;\n');

		// Match by name: macOS FSEvents can also report the fixture's setup files
		expect(await waitForEvent(iterator, event => path.basename(event.path) === 'new.js')).toStrictEqual({
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'create',
			listed: false,
		});
	});

	await test('unwatches directories used only for unlisted creates', async () => {
		const fixture = disposeAfterTest(await createFixture());
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));

		watcher.watchDirectory(fixture.path);
		expect(watcher.stats().handles).toBe(1);

		watcher.unwatchDirectory(fixture.path);
		expect(watcher.stats().handles).toBe(0);
	});

	await test('re-homes a missing file to its real directory after creation', async () => {
		const fixture = disposeAfterTest(await createFixture());
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('src/entry.js');

		watcher.add(filePath);
		expect(watcher.stats().directories).toBe(1);

		fs.mkdirSync(path.dirname(filePath));
		fs.writeFileSync(filePath, 'export const value = 1;\n');
		expect(await waitForEvent(iterator, event => event.type === 'create')).toStrictEqual({
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'create',
			listed: true,
		});

		fs.appendFileSync(filePath, '// changed after re-home\n');
		const changeEvent = await waitForEvent(iterator, event => event.path === filePath);
		expect(changeEvent.listed).toBe(true);
		expect(changeEvent.realPath).toBe(fs.realpathSync.native(filePath));
	});

	await test('cleans up polling watchers with their exact listener', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({
			debounce: false,
			poll: 20,
		}));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('entry.js');

		watcher.add(filePath);
		expect(watcher.stats().handles).toBe(2);

		fs.appendFileSync(filePath, '// change\n');
		const event = await waitForEvent(iterator, batchEvent => batchEvent.path === filePath);
		expect(event.listed).toBe(true);

		watcher.close();
		expect(watcher.stats().handles).toBe(0);
	});

	await test('abort signal rejects a pending iterator read', async () => {
		const reason = new Error('stop watching');
		const controller = new AbortController();
		const watcher = disposeAfterTest(createFileWatcher({ signal: controller.signal }));
		const iterator = watcher[Symbol.asyncIterator]();
		const read = iterator.next();

		controller.abort(reason);

		let thrown: unknown;
		try {
			await read;
		} catch (error) {
			thrown = error;
		}
		expect(thrown).toBe(reason);
	});

	await test('returning from the iterator closes the watcher', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher());
		const iterator = watcher[Symbol.asyncIterator]();

		watcher.add(fixture.getPath('entry.js'));
		expect(watcher.stats().handles).toBe(1);
		await iterator.return?.();
		expect(watcher.stats().handles).toBe(0);
	});

	// Holds the pending read so the next assertion can reuse it:
	// a second concurrent next() is rejected
	const expectIdle = async (
		pendingRead: Promise<IteratorResult<WatchEvent[]>>,
		duration: number,
	) => {
		const result = await Promise.race([
			pendingRead,
			delay(duration).then(() => 'idle' as const),
		]);
		expect(result).toBe('idle');
	};

	await test('creates a missing file after each ancestor appears in a separate turn', async () => {
		const fixture = disposeAfterTest(await createFixture());
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('a/b/entry.js');

		watcher.add(filePath);
		fs.mkdirSync(fixture.getPath('a'));
		await delay(200);
		fs.mkdirSync(fixture.getPath('a/b'));
		await delay(200);
		fs.writeFileSync(filePath, 'export const value = 1;\n');

		// No unrelated write: the watcher must advance through each created ancestor
		expect(await waitForBatch(iterator)).toStrictEqual([{
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'create',
			listed: true,
		}]);
		expect(watcher.stats().directories).toBe(1);
	});

	await test('creates a missing file when its ancestors appear in one turn', async () => {
		const fixture = disposeAfterTest(await createFixture());
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('a/b/entry.js');

		watcher.add(filePath);
		fs.mkdirSync(path.dirname(filePath), { recursive: true });
		fs.writeFileSync(filePath, 'export const value = 1;\n');

		expect(await waitForBatch(iterator)).toStrictEqual([{
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'create',
			listed: true,
		}]);
	});

	await test('recovers a file after its parent directory is deleted and recreated', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'src/entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('src/entry.js');

		watcher.add(filePath);
		fs.rmSync(path.dirname(filePath), { recursive: true });
		await waitForEvent(iterator, event => event.type === 'delete');

		fs.mkdirSync(path.dirname(filePath));
		await delay(200);
		fs.writeFileSync(filePath, 'export const value = 2;\n');
		await waitForEvent(iterator, event => event.type === 'create');

		fs.appendFileSync(filePath, '// changed after recovery\n');
		const changeEvent = await waitForEvent(iterator, event => event.path === filePath);
		expect(changeEvent.type).toBe('change');
		expect(watcher.stats().directories).toBe(1);
	});

	await test('follows a retargeted symlink and releases the old target directory', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'a/.keep': '',
			'b/target.js': 'export const value = "b";\n',
			'c/target.js': 'export const value = "c";\n',
		}));
		const linkPath = fixture.getPath('a/link.js');
		const oldTarget = fixture.getPath('b/target.js');
		const newTarget = fixture.getPath('c/target.js');
		fs.symlinkSync(path.join('..', 'b', 'target.js'), linkPath);
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();

		watcher.add(linkPath);
		expect(watcher.stats().directories).toBe(2);

		fs.appendFileSync(oldTarget, '// old target\n');
		expect(await waitForBatch(iterator)).toStrictEqual([{
			path: linkPath,
			realPath: fs.realpathSync.native(oldTarget),
			type: 'change',
			listed: true,
		}]);

		fs.symlinkSync(path.join('..', 'c', 'target.js'), `${linkPath}.tmp`);
		fs.renameSync(`${linkPath}.tmp`, linkPath);
		expect(await waitForBatch(iterator)).toStrictEqual([{
			path: linkPath,
			realPath: fs.realpathSync.native(newTarget),
			type: 'change',
			listed: true,
		}]);
		expect(watcher.stats().directories).toBe(2);

		// The first edit of the new target is seen without touching the old one
		fs.appendFileSync(newTarget, '// new target\n');
		expect(await waitForBatch(iterator)).toStrictEqual([{
			path: linkPath,
			realPath: fs.realpathSync.native(newTarget),
			type: 'change',
			listed: true,
		}]);

		fs.appendFileSync(oldTarget, '// no longer linked\n');
		await expectIdle(iterator.next(), 300);
	});

	await test('checks only affected paths on unrelated notifications', async () => {
		const fixture = disposeAfterTest(await createFixture());
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		for (let index = 0; index < 200; index += 1) {
			watcher.add(fixture.getPath(`missing/${index}.js`));
		}
		watcher.watchDirectory(fixture.path);

		let calls = 0;
		const countCalls = (
			target: Record<string, unknown>,
			key: string,
		) => {
			const original = target[key] as (...args: unknown[]) => unknown;
			target[key] = (...args: unknown[]) => {
				calls += 1;
				return original.apply(target, args);
			};
			return () => {
				target[key] = original;
			};
		};
		const fsObject = fs as unknown as Record<string, unknown>;
		const restores = [
			countCalls(fsObject, 'statSync'),
			countCalls(fsObject, 'lstatSync'),
			countCalls(fsObject, 'accessSync'),
			countCalls(fs.realpathSync as unknown as Record<string, unknown>, 'native'),
		];
		disposeAfterTest({
			[Symbol.dispose]: () => {
				for (const restore of restores) {
					restore();
				}
			},
		});

		const lastPath = fixture.getPath('unrelated-19.js');
		for (let index = 0; index < 20; index += 1) {
			fs.writeFileSync(fixture.getPath(`unrelated-${index}.js`), '');
		}

		// The unlisted create of the last write marks the end of the notifications
		await waitForEvent(iterator, event => event.path === lastPath);

		// A full scan would check all 200 missing files on each notification
		expect(calls).toBeLessThan(200);
	});

	await test('reports one batch for one save with polling enabled', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({
			debounce: 50,
			poll: 100,
		}));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('entry.js');

		watcher.add(filePath);
		await delay(250);
		fs.appendFileSync(filePath, '// change\n');

		expect(await waitForBatch(iterator)).toStrictEqual([{
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'change',
			listed: true,
		}]);

		// The polling stat sees the same snapshot as the native notification
		await expectIdle(iterator.next(), 400);
	});

	await test('reports changes and deletes of existing children in watched directories', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'existing.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('existing.js');
		const fileRealPath = fs.realpathSync.native(filePath);

		watcher.watchDirectory(fixture.path);
		fs.appendFileSync(filePath, '// change\n');
		expect(await waitForEvent(iterator, event => event.path === filePath)).toStrictEqual({
			path: filePath,
			realPath: fileRealPath,
			type: 'change',
			listed: false,
		});

		fs.rmSync(filePath);
		expect(await waitForEvent(iterator, event => event.type === 'delete')).toStrictEqual({
			path: filePath,
			realPath: fileRealPath,
			type: 'delete',
			listed: false,
		});

		fs.writeFileSync(filePath, 'export const value = 2;\n');
		expect(await waitForEvent(iterator, event => event.type === 'create')).toStrictEqual({
			path: filePath,
			realPath: fileRealPath,
			type: 'create',
			listed: false,
		});
	});

	await test('clear discards events queued for the previous graph', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: false }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('entry.js');

		watcher.add(filePath);
		fs.appendFileSync(filePath, '// change\n');

		// Let the native notification queue its event before the graph resets
		await delay(200);
		watcher.clear();

		expect(watcher.stats().files).toBe(0);
		await expectIdle(iterator.next(), 300);
	});

	await test('rejects overlapping reads and settles the pending read on close', async () => {
		const watcher = disposeAfterTest(createFileWatcher());
		const iterator = watcher[Symbol.asyncIterator]();
		const firstRead = iterator.next();

		let thrown: unknown;
		try {
			await iterator.next();
		} catch (error) {
			thrown = error;
		}
		expect((thrown as Error).message).toBe('File watcher iterator does not support concurrent next() calls');

		watcher.close();
		expect(await waitForResult(firstRead)).toStrictEqual({
			done: true,
			value: undefined,
		});
	});

	await test('watches literal paths containing glob characters', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'{env}/[id]/(group)/!bang.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const filePath = fixture.getPath('{env}/[id]/(group)/!bang.js');

		watcher.add(filePath);
		fs.appendFileSync(filePath, '// change\n');

		expect(await waitForEvent(iterator, event => event.path === filePath)).toStrictEqual({
			path: filePath,
			realPath: fs.realpathSync.native(filePath),
			type: 'change',
			listed: true,
		});
	});

	await test('watches dotfiles and files inside hidden directories', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'.env': 'VALUE=1\n',
			'.hidden/config.js': 'export const value = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const dotfilePath = fixture.getPath('.env');
		const hiddenFilePath = fixture.getPath('.hidden/config.js');

		watcher.add(dotfilePath);
		watcher.add(hiddenFilePath);

		fs.appendFileSync(dotfilePath, 'VALUE=2\n');
		const dotfileEvent = await waitForEvent(iterator, event => event.path === dotfilePath);
		expect(dotfileEvent.type).toBe('change');

		fs.appendFileSync(hiddenFilePath, '// change\n');
		const hiddenFileEvent = await waitForEvent(iterator, event => event.path === hiddenFilePath);
		expect(hiddenFileEvent.type).toBe('change');
	});

	await test('remove stops reporting retired files and releases unused directory handles', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'a.js': 'export const a = 1;\n',
			'b.js': 'export const b = 1;\n',
		}));
		const watcher = disposeAfterTest(createFileWatcher({ debounce: 20 }));
		const iterator = watcher[Symbol.asyncIterator]();
		const aPath = fixture.getPath('a.js');
		const bPath = fixture.getPath('b.js');

		watcher.add(aPath);
		watcher.add(bPath);
		expect(watcher.stats().files).toBe(2);
		expect(watcher.stats().handles).toBe(1);

		// Removing one file keeps the shared directory handle active for the sibling
		watcher.remove(aPath);
		expect(watcher.stats().files).toBe(1);
		expect(watcher.stats().handles).toBe(1);

		fs.appendFileSync(aPath, '// retired\n');
		const pending = iterator.next();
		await expectIdle(pending, 250);

		fs.appendFileSync(bPath, '// still active\n');
		const result = await waitForResult(pending);
		expect(result.done).toBe(false);
		expect(result.value).toStrictEqual([{
			path: bPath,
			realPath: fs.realpathSync.native(bPath),
			type: 'change',
			listed: true,
		}]);

		// Removing the last file in the directory releases the OS directory handle
		watcher.remove(bPath);
		expect(watcher.stats().files).toBe(0);
		expect(watcher.stats().handles).toBe(0);
	});
});

await describe('ipc', async () => {
	await test('child ipc is undefined without parent environment', () => {
		expect(connectIpc()).toBe(undefined);
	});

	await test('debugs rejected child ipc connections', async () => {
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`import { connectIpc } from ${JSON.stringify(sourceIpcUrl)}; connectIpc();`,
			],
			{
				stdio: [
					'ignore',
					'ignore',
					'pipe',
				],
				env: {
					...process.env,
					NODE_WATCHER_HOOK_DEBUG: '1',
					NODE_WATCHER_HOOK_FD: '3',
					NODE_WATCHER_HOOK_PID: '0',
				},
			},
		);
		if (!child.stderr) {
			throw new Error('Expected stderr pipe');
		}
		const stderr = readStreamText(child.stderr);
		const [exitCode] = await once(child, 'exit');

		expect(exitCode).toBe(0);
		expect(await stderr).toContain('connectIpc() refused: NODE_WATCHER_HOOK_PID=');
	});

	await test('debugs failed child ipc sends', async () => {
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`
					import { connectIpc } from ${JSON.stringify(sourceIpcUrl)};
					connectIpc()?.send({ type: 'debug' });
				`,
			],
			{
				stdio: [
					'ignore',
					'ignore',
					'pipe',
				],
				env: {
					...process.env,
					NODE_WATCHER_HOOK_DEBUG: '1',
					NODE_WATCHER_HOOK_FD: '999999',
					NODE_WATCHER_HOOK_PID: String(process.pid),
				},
			},
		);
		if (!child.stderr) {
			throw new Error('Expected stderr pipe');
		}
		const stderr = readStreamText(child.stderr);
		const [exitCode] = await once(child, 'exit');

		expect(exitCode).toBe(0);
		expect(await stderr).toContain('connectIpc().send() failed:');
	});

	await test('parses frames split across chunks and exposes unknown messages', async () => {
		const stream = new PassThrough();
		const iterator = readFrames(stream)[Symbol.asyncIterator]();

		const dependencyFrame = encodeFrame({
			type: 'dependency',
			path: '/tmp/file.js',
		});
		const signalFrame = encodeFrame({
			type: 'signal',
			signal: 'SIGINT',
		});

		const dependency = waitForResult(iterator.next());
		stream.write(dependencyFrame.subarray(0, 2));
		stream.write(dependencyFrame.subarray(2, 5));
		stream.write(Buffer.concat([
			dependencyFrame.subarray(5),
			signalFrame,
		]));
		const dependencyResult = await dependency;
		expect(dependencyResult.value).toStrictEqual({
			type: 'dependency',
			path: '/tmp/file.js',
		});

		const signalResult = await waitForResult(iterator.next());
		expect(signalResult.value).toStrictEqual({
			type: 'signal',
			signal: 'SIGINT',
		});
		stream.destroy();
	});

	await test('parent ipc read drops frames without a string type', async () => {
		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`
					import { connectIpc } from ${JSON.stringify(sourceIpcUrl)};
					const parent = connectIpc();
					parent?.send(null);
					parent?.send({});
					parent?.send({ type: 1 });
					parent?.send({ type: 'signal', signal: 'SIGINT' });
				`,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const iterator = ipc.read(child)[Symbol.asyncIterator]();
		const message = await waitForResult(iterator.next());
		await exit;

		expect(message.value).toStrictEqual({
			type: 'signal',
			signal: 'SIGINT',
		});
	});

	await test('filters dependency frames from mixed messages', async () => {
		const stream = new PassThrough();
		const iterator = readDependencies(readFrames(stream))[Symbol.asyncIterator]();
		const dependency = waitForResult(iterator.next());

		stream.write(encodeFrame({
			type: 'signal',
			signal: 'SIGINT',
		}));
		stream.write(encodeFrame({
			type: 'dependency',
			path: '/tmp/file.js',
		}));

		const dependencyResult = await dependency;
		expect(dependencyResult.value).toStrictEqual({ path: '/tmp/file.js' });
		stream.destroy();
	});

	await test('normalizes dependency file URLs and drops non-file paths', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.js': 'import "./dependency.js";\n',
			'dependency.js': 'export const value = 1;\n',
		}));
		const entryPath = fixture.getPath('entry.js');
		const dependencyPath = fixture.getPath('dependency.js');
		const entryUrl = pathToFileURL(entryPath);
		entryUrl.search = '?cache=1';
		entryUrl.hash = '#parent';
		const dependencyUrl = pathToFileURL(dependencyPath);
		dependencyUrl.search = '?raw';
		dependencyUrl.hash = '#child';

		const stream = new PassThrough();
		const dependencies = collect(readDependencies(readFrames(stream)));
		stream.end(Buffer.concat([
			encodeFrame({
				type: 'dependency',
				path: dependencyUrl.toString(),
				parentPath: entryUrl.toString(),
			}),
			encodeFrame({
				type: 'dependency',
				path: dependencyPath,
				parentPath: 'data:text/javascript,export default 1',
			}),
			encodeFrame({
				type: 'dependency',
				path: dependencyPath,
				missing: true,
			}),
			encodeFrame({
				type: 'dependency',
				path: 'node:fs',
			}),
			encodeFrame({
				type: 'dependency',
				path: 'data:text/javascript,export default 1',
			}),
			encodeFrame({
				type: 'dependency',
				path: 'react',
			}),
			encodeFrame({
				type: 'dependency',
				path: 'file:///bad%ZZ',
			}),
		]));

		expect(await dependencies).toStrictEqual([
			{
				path: dependencyPath,
				parentPath: entryPath,
			},
			{ path: dependencyPath },
			{
				path: dependencyPath,
				missing: true,
			},
		]);
	});

	await test('child ipc writes to inherited fd from a child process', async () => {
		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`import { connectIpc } from ${JSON.stringify(pathToFileURL(path.resolve('src/ipc.ts')).toString())}; connectIpc()?.send({ type: 'dependency', path: '/tmp/from-child.js' });`,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const iterator = readDependencies(ipc.read(child))[Symbol.asyncIterator]();
		const dependency = waitForResult(iterator.next());

		await exit;
		const dependencyResult = await dependency;
		expect(dependencyResult.value).toStrictEqual({ path: '/tmp/from-child.js' });
	});

	await test('parent ipc composes with an existing node ipc stdio slot', async () => {
		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
				'ipc',
			],
		});
		expect(ipc.fd).toBe(4);

		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`import { connectIpc } from ${JSON.stringify(pathToFileURL(path.resolve('src/ipc.ts')).toString())}; process.send?.({ type: 'node-ipc' }); connectIpc()?.send({ type: 'dependency', path: '/tmp/composed.js' });`,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const message = once(child, 'message');
		const iterator = readDependencies(ipc.read(child))[Symbol.asyncIterator]();
		const dependency = waitForResult(iterator.next());

		const messageResult = await message;
		expect(messageResult[0]).toStrictEqual({ type: 'node-ipc' });
		await exit;
		const dependencyResult = await dependency;
		expect(dependencyResult.value).toStrictEqual({ path: '/tmp/composed.js' });
	});

	await test('parent ipc composes with existing custom user stdio pipes', async () => {
		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
				'pipe',
			],
		});
		expect(ipc.fd).toBe(4);

		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`
					import fs from 'node:fs';
					import { connectIpc } from ${JSON.stringify(sourceIpcUrl)};
					fs.writeSync(3, 'user-pipe-payload');
					connectIpc()?.send({ type: 'dependency', path: '/tmp/with-user-pipe.js' });
				`,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const userPipe = child.stdio[3];
		if (!userPipe) {
			throw new Error('Expected user pipe at stdio[3]');
		}
		const exit = once(child, 'exit');
		const userPayload = readStreamText(userPipe as AsyncIterable<Buffer | string>);
		const dependencies = await collect(readDependencies(ipc.read(child)));
		await exit;

		expect(await userPayload).toBe('user-pipe-payload');
		expect(dependencies).toStrictEqual([{ path: '/tmp/with-user-pipe.js' }]);
	});

	await test('child ipc can write from worker threads', async () => {
		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const ipcUrl = pathToFileURL(path.resolve('src/ipc.ts')).toString();
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`
					import { Worker } from 'node:worker_threads';
					import { connectIpc } from ${JSON.stringify(ipcUrl)};

					const parent = connectIpc();
					for (let index = 0; index < 20; index += 1) {
						parent?.send({ type: 'dependency', path: "/tmp/main-" + index + "-${'x'.repeat(1500)}" });
					}

					const worker = new Worker(
						${JSON.stringify(`
							import { connectIpc } from ${JSON.stringify(ipcUrl)};
							const parent = connectIpc();
							for (let index = 0; index < 20; index += 1) {
								parent?.send({ type: 'dependency', path: "/tmp/worker-" + index + "-${'y'.repeat(1500)}" });
							}
						`)},
						{ eval: true, type: 'module' },
					);
					worker.on('exit', code => process.exit(code ?? 0));
				`,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const dependencies = await collect(readDependencies(ipc.read(child)));
		await exit;

		expect(dependencies).toHaveLength(40);
		expect(dependencies.filter(event => event.path.startsWith('/tmp/main-'))).toHaveLength(20);
		expect(dependencies.filter(event => event.path.startsWith('/tmp/worker-'))).toHaveLength(20);
	});

	await test('child ipc can write from loader threads', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'loader-target.js': 'export const value = 1;\n',
		}));
		const dependencyPath = fixture.getPath('loader-target.js');
		const loaderUrl = `data:text/javascript,${encodeURIComponent(`
			import { connectIpc } from ${JSON.stringify(sourceIpcUrl)};

			export function initialize() {
				connectIpc()?.send({
					type: 'dependency',
					path: ${JSON.stringify(dependencyPath)}
				});
			}
		`)}`;
		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`
					import { register } from 'node:module';
					register(${JSON.stringify(loaderUrl)}, import.meta.url);
					await import('node:fs');
				`,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const iterator = readDependencies(ipc.read(child))[Symbol.asyncIterator]();
		const dependency = await waitForResult(iterator.next());
		await exit;

		expect(dependency.value).toStrictEqual({ path: dependencyPath });
	});

	await test('child ipc ignores inherited env in grandchildren', async () => {
		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'--eval',
				`
					import { spawn } from 'node:child_process';
					const child = spawn(
						process.execPath,
						[
							'--input-type=module',
							'--eval',
							${JSON.stringify(`import { connectIpc } from ${JSON.stringify(pathToFileURL(path.resolve('src/ipc.ts')).toString())}; connectIpc()?.send({ type: 'dependency', path: '/tmp/from-grandchild.js' });`)},
						],
						{
							stdio: ['ignore', 'ignore', 'ignore', 'pipe'],
							env: process.env,
						},
					);
					child.on('exit', code => process.exit(code ?? 0));
				`,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const dependencies = await collect(readDependencies(ipc.read(child)));
		await exit;

		expect(dependencies).toStrictEqual([]);
	});
});

await describe('dependency feed', async () => {
	await test('reports resolved ESM child and parent paths from register hook', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.mjs': 'import "./dependency.mjs";\n',
			'dependency.mjs': 'export const value = 1;\n',
		}));
		const entryPath = fixture.getPath('entry.mjs');
		const dependencyPath = fixture.getPath('dependency.mjs');

		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const child = spawn(
			process.execPath,
			[
				'--import',
				sourceRegisterUrl,
				entryPath,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const dependencies = await collect(
			readDependencies(ipc.read(child)),
		);
		await exit;

		expect(dependencies.some(event => (
			event.path === dependencyPath
			&& event.parentPath === entryPath
		))).toBe(true);
	});

	await test('reports resolved CJS child and parent paths from register hook', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.cjs': 'require("./dependency.cjs");\n',
			'dependency.cjs': 'exports.value = 1;\n',
		}));
		const entryPath = fixture.getPath('entry.cjs');
		const dependencyPath = fixture.getPath('dependency.cjs');

		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const child = spawn(
			process.execPath,
			[
				'--import',
				sourceRegisterUrl,
				entryPath,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const dependencies = await collect(
			readDependencies(ipc.read(child)),
		);
		await exit;

		expect(dependencies.some(event => (
			event.path === dependencyPath
			&& event.parentPath === entryPath
		))).toBe(true);
	});

	await test('reports missing relative CJS dependency candidates', async () => {
		const fixture = disposeAfterTest(await createFixture({
			'entry.cjs': 'require("./missing.cjs");\n',
		}));
		const entryPath = fixture.getPath('entry.cjs');
		const missingPath = fixture.getPath('missing.cjs');

		const ipc = createIpc({
			stdio: [
				'ignore',
				'ignore',
				'ignore',
			],
		});
		const child = spawn(
			process.execPath,
			[
				'--import',
				sourceRegisterUrl,
				entryPath,
			],
			{
				stdio: ipc.stdio,
				env: {
					...process.env,
					...ipc.env,
				},
			},
		);
		const exit = once(child, 'exit');
		const dependencies = await collect(
			readDependencies(ipc.read(child)),
		);
		await exit;

		expect(dependencies.filter(event => event.missing)).toStrictEqual([
			{
				path: missingPath,
				parentPath: entryPath,
				missing: true,
			},
		]);
	});
});

await import('./worker-dependencies.ts');
