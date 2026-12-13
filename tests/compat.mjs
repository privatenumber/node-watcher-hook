import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import process from 'node:process';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { text } from 'node:stream/consumers';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { createIpc, readDependencies } from '../dist/ipc.mjs';
import { createFileWatcher } from '../dist/watcher.mjs';

const require = createRequire(import.meta.url);

const waitForResult = async (
	promise,
	timeout = 3000,
) => Promise.race([
	promise,
	delay(timeout).then(() => {
		throw new Error('Timed out waiting for event');
	}),
]);

const testWatcher = async () => {
	const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'node-watcher-hook-compat-'));
	const filePath = path.join(directory, 'entry.js');
	fs.writeFileSync(filePath, 'export const value = 1;\n');

	const watcher = createFileWatcher({ debounce: false });
	try {
		const iterator = watcher[Symbol.asyncIterator]();
		watcher.add(filePath);
		fs.appendFileSync(filePath, '// change\n');
		const result = await waitForResult(iterator.next());
		assert.equal(result.done, false);
		assert.equal(result.value[0].path, filePath);
	} finally {
		watcher.close();
		fs.rmSync(directory, {
			recursive: true,
			force: true,
		});
	}
};

const testIpc = async () => {
	const ipc = createIpc({ stdio: ['ignore'] });
	assert.equal(ipc.fd, 3);
	const child = spawn(
		process.execPath,
		[
			'--input-type=module',
			'--eval',
			`import { connectIpc } from ${JSON.stringify(pathToFileURL(path.resolve('dist/ipc.mjs')).toString())}; process.stdout.write('output'); connectIpc()?.send({ type: 'dependency', path: '/tmp/compat.js' });`,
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
	const output = text(child.stdout);
	const iterator = readDependencies(ipc.read(child))[Symbol.asyncIterator]();
	const result = await waitForResult(iterator.next());
	await exit;
	assert.equal(await output, 'output');
	assert.equal(result.done, false);
	assert.deepEqual(result.value, { path: '/tmp/compat.js' });
};

const testLoaderThreadIpc = async () => {
	const dependencyPath = path.join(os.tmpdir(), 'node-watcher-hook-loader-thread.js');
	const loaderUrl = `data:text/javascript,${encodeURIComponent(`
		import { connectIpc } from ${JSON.stringify(
			pathToFileURL(path.resolve('dist/ipc.mjs')).toString(),
		)};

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
	const result = await waitForResult(iterator.next());
	await exit;
	assert.equal(result.done, false);
	assert.deepEqual(result.value, { path: dependencyPath });
};

const testCommonJsExports = () => {
	const index = require('node-watcher-hook');
	// These intentionally use public package subpaths to verify the export map.
	// eslint-disable-next-line import-x/extensions
	const ipc = require('node-watcher-hook/ipc');
	// eslint-disable-next-line import-x/extensions
	const register = require('node-watcher-hook/register');
	// eslint-disable-next-line import-x/extensions
	const watcher = require('node-watcher-hook/watcher');

	assert.equal(typeof index.observeDependencies, 'function');
	assert.equal(typeof ipc.createIpc, 'function');
	assert.equal(typeof ipc.connectIpc, 'function');
	assert.equal(typeof ipc.readDependencies, 'function');
	assert.equal(typeof watcher.createFileWatcher, 'function');
	assert.deepEqual(Object.keys(register), []);
};

await testWatcher();
await testIpc();
await testLoaderThreadIpc();
testCommonJsExports();

console.log('compat tests passed');
