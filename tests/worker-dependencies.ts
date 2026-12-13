import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import {
	describe, expect, onTestFinish, test,
} from 'manten';
import { createFixture } from 'fs-fixture';
import { createIpc, readDependencies } from '../src/ipc.ts';

const registerEsmPath = path.resolve('dist/register.mjs');
const registerCjsPath = path.resolve('dist/register.cjs');
const watchRestartPath = path.resolve('examples/watch-restart.mjs');

const ensureBuilt = () => {
	if (!fs.existsSync(registerEsmPath) || !fs.existsSync(registerCjsPath)) {
		throw new Error('Build dist/ with `pnpm build` before running worker dependency tests');
	}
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

const waitForOutput = async (
	getOutput: () => string,
	matcher: (output: string) => boolean,
	timeout = 10_000,
) => {
	const deadline = performance.now() + timeout;
	while (performance.now() < deadline) {
		const current = getOutput();
		if (matcher(current)) {
			return current;
		}
		await delay(25);
	}
	throw new Error(`Timed out waiting for supervisor output. Current output:\n${getOutput()}`);
};

const startSupervisor = (
	entryPath: string,
) => {
	const supervisor = spawn(
		process.execPath,
		[
			watchRestartPath,
			'--debounce=20',
			entryPath,
		],
		{
			stdio: [
				'ignore',
				'pipe',
				'pipe',
			],
		},
	);

	let stdout = '';
	let stderr = '';
	supervisor.stdout.setEncoding('utf8');
	supervisor.stderr.setEncoding('utf8');
	supervisor.stdout.on('data', (chunk: string) => {
		stdout += chunk;
	});
	supervisor.stderr.on('data', (chunk: string) => {
		stderr += chunk;
	});

	const exit = once(supervisor, 'exit') as Promise<[number | null, NodeJS.Signals | null]>;
	const stop = async () => {
		if (supervisor.exitCode === null && supervisor.signalCode === null) {
			supervisor.kill('SIGINT');
			const settled = await Promise.race([
				exit.then(() => true),
				delay(3000).then(() => false),
			]);
			if (!settled) {
				supervisor.kill('SIGKILL');
				await exit;
			}
		}
		return exit;
	};

	onTestFinish(async () => {
		await stop();
	});

	return {
		exit,
		stop,
		getStdout: () => stdout,
		getStderr: () => stderr,
		waitForStdout: (text: string, timeout?: number) => waitForOutput(
			() => stdout,
			output => output.includes(text),
			timeout,
		),
		waitForStderr: (text: string, timeout?: number) => waitForOutput(
			() => stderr,
			output => output.includes(text),
			timeout,
		),
	};
};

await describe('worker dependencies', async () => {
	await test('register --import reports worker-only ESM dependencies', async () => {
		ensureBuilt();
		const fixture = await createFixture({
			'entry.mjs': `
				import { Worker } from 'node:worker_threads';
				import { once } from 'node:events';
				const worker = new Worker(new URL('./worker.mjs', import.meta.url));
				const [code] = await once(worker, 'exit');
				process.exitCode = code;
			`,
			'worker.mjs': 'import "./worker-only.mjs";\n',
			'worker-only.mjs': 'export const value = 1;\n',
		});
		onTestFinish(() => fixture.rm());

		const entryPath = fixture.getPath('entry.mjs');
		const workerPath = fixture.getPath('worker.mjs');
		const workerOnlyPath = fixture.getPath('worker-only.mjs');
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
				'--import',
				pathToFileURL(registerEsmPath).toString(),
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
		const dependencies = await collect(readDependencies(ipc.read(child)));
		const [code] = await exit;

		expect(code).toBe(0);
		expect(dependencies.some(event => (
			event.path === workerOnlyPath
			&& event.parentPath === workerPath
		))).toBe(true);
	});

	await test('register --require reports worker-only CJS dependencies', async () => {
		ensureBuilt();
		const fixture = await createFixture({
			'entry.cjs': `
				const path = require('node:path');
				const { Worker } = require('node:worker_threads');
				const worker = new Worker(path.join(__dirname, 'worker.cjs'));
				worker.on('exit', (code) => {
					process.exitCode = code;
				});
			`,
			'worker.cjs': 'require("./worker-only.cjs");\n',
			'worker-only.cjs': 'exports.value = 1;\n',
		});
		onTestFinish(() => fixture.rm());

		const entryPath = fixture.getPath('entry.cjs');
		const workerPath = fixture.getPath('worker.cjs');
		const workerOnlyPath = fixture.getPath('worker-only.cjs');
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
				'--require',
				registerCjsPath,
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
		const dependencies = await collect(readDependencies(ipc.read(child)));
		const [code] = await exit;

		expect(code).toBe(0);
		expect(dependencies.some(event => (
			event.path === workerOnlyPath
			&& event.parentPath === workerPath
		))).toBe(true);
	});

	await test('register forwards concurrent and nested worker dependencies intact', async () => {
		ensureBuilt();
		const fixture = await createFixture({
			'entry.mjs': `
				import { Worker } from 'node:worker_threads';
				import { once } from 'node:events';
				const workers = [0, 1, 2, 3].map((index) => new Worker(
					new URL('./worker.mjs', import.meta.url),
					{ workerData: index },
				));
				const codes = await Promise.all(workers.map(async (worker) => {
					const [code] = await once(worker, 'exit');
					return code;
				}));
				process.exitCode = codes.find(code => code !== 0) ?? 0;
			`,
			'worker.mjs': `
				import { Worker, workerData } from 'node:worker_threads';
				import { once } from 'node:events';
				await import(\`./dep-\${workerData}.mjs\`);
				if (workerData === 0) {
					const nested = new Worker(new URL('./nested.mjs', import.meta.url));
					const [code] = await once(nested, 'exit');
					process.exitCode = code;
				}
			`,
			'nested.mjs': 'import "./nested-dep.mjs";\n',
			'nested-dep.mjs': 'export const value = "nested";\n',
			'dep-0.mjs': 'export const value = 0;\n',
			'dep-1.mjs': 'export const value = 1;\n',
			'dep-2.mjs': 'export const value = 2;\n',
			'dep-3.mjs': 'export const value = 3;\n',
		});
		onTestFinish(() => fixture.rm());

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
				'--import',
				pathToFileURL(registerEsmPath).toString(),
				fixture.getPath('entry.mjs'),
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
		const [code] = await exit;

		expect(code).toBe(0);
		const observedPaths = new Set(dependencies.map(event => event.path));
		for (const file of [
			'dep-0.mjs',
			'dep-1.mjs',
			'dep-2.mjs',
			'dep-3.mjs',
			'nested.mjs',
			'nested-dep.mjs',
		]) {
			expect(observedPaths.has(fixture.getPath(file))).toBe(true);
		}
	});

	await test('consumer restarts when editing a worker-only dependency', async () => {
		ensureBuilt();
		const fixture = await createFixture({
			'entry.mjs': `
				import { Worker } from 'node:worker_threads';
				import { once } from 'node:events';
				const worker = new Worker(new URL('./worker.mjs', import.meta.url));
				const [code] = await once(worker, 'exit');
				process.exitCode = code;
			`,
			'worker.mjs': `
				import { value } from './worker-only.mjs';
				console.log(\`WORKER_VALUE=\${value}\`);
			`,
			'worker-only.mjs': 'export const value = "initial";\n',
		});
		const supervisor = startSupervisor(fixture.getPath('entry.mjs'));
		onTestFinish(() => fixture.rm());
		await supervisor.waitForStdout('WORKER_VALUE=initial');
		await supervisor.waitForStdout('Child exited with code 0. Waiting for changes.');

		const workerOnlyPath = fixture.getPath('worker-only.mjs');
		fs.writeFileSync(`${workerOnlyPath}.tmp`, 'export const value = "updated";\n');
		fs.renameSync(`${workerOnlyPath}.tmp`, workerOnlyPath);

		await supervisor.waitForStdout('WORKER_VALUE=updated');
		const [exitCode, signal] = await supervisor.stop();
		if (process.platform === 'win32') {
			expect(signal).toBe('SIGINT');
		} else {
			expect(exitCode).toBe(130);
		}
	}, 20_000);

	await test('interrupted worker does not discard the last complete dependency graph', async () => {
		ensureBuilt();
		const fixture = await createFixture({
			'entry.mjs': `
				import fs from 'node:fs';
				import { Worker } from 'node:worker_threads';
				import { once } from 'node:events';
				const flagPath = new URL('./terminate-once', import.meta.url);
				const shouldTerminate = fs.existsSync(flagPath);
				if (shouldTerminate) {
					fs.rmSync(flagPath);
				}
				const worker = new Worker(
					new URL('./worker.mjs', import.meta.url),
					{ workerData: { shouldTerminate } },
				);
				if (shouldTerminate) {
					await once(worker, 'message');
					await worker.terminate();
					process.exitCode = 1;
				} else {
					const [code] = await once(worker, 'exit');
					process.exitCode = code;
				}
			`,
			'worker.mjs': `
				import { parentPort, workerData } from 'node:worker_threads';
				const a = await import('./dep-a.mjs');
				if (workerData.shouldTerminate) {
					parentPort.postMessage('before-b');
					await new Promise(() => {});
				}
				const b = await import('./dep-b.mjs');
				console.log(\`WORKER_VALUES=\${a.value},\${b.value}\`);
			`,
			'dep-a.mjs': 'export const value = "a1";\n',
			'dep-b.mjs': 'export const value = "b1";\n',
		});
		const supervisor = startSupervisor(fixture.getPath('entry.mjs'));
		onTestFinish(() => fixture.rm());
		await supervisor.waitForStdout('WORKER_VALUES=a1,b1');
		await supervisor.waitForStdout('Child exited with code 0. Waiting for changes.');

		// Trigger Run 2 where the worker is terminated before importing dep-b.mjs
		fs.writeFileSync(fixture.getPath('terminate-once'), '');
		fs.writeFileSync(fixture.getPath('dep-a.mjs'), 'export const value = "a2";\n');
		await supervisor.waitForStdout('Child exited with code 1. Waiting for changes.');
		expect(supervisor.getStderr()).not.toContain('Dependency reader failed:');

		// dep-b.mjs was absent from Run 2, so editing it must still trigger Run 3
		fs.writeFileSync(fixture.getPath('dep-b.mjs'), 'export const value = "b2";\n');
		await supervisor.waitForStdout('WORKER_VALUES=a2,b2');
		await supervisor.stop();
	}, 20_000);

	await test('failed IPC stream does not discard the last complete worker graph', async () => {
		ensureBuilt();
		const fixture = await createFixture({
			'entry.mjs': `
				import fs from 'node:fs';
				import { Worker } from 'node:worker_threads';
				import { once } from 'node:events';
				const flagPath = new URL('./corrupt-once', import.meta.url);
				if (fs.existsSync(flagPath)) {
					fs.rmSync(flagPath);
					const fd = Number(process.env.NODE_WATCHER_HOOK_FD);
					// Truncated frame: header claims 10 bytes, only 1 byte follows.
					fs.writeSync(fd, Buffer.from([0, 0, 0, 10, 123]));
				} else {
					const worker = new Worker(new URL('./worker.mjs', import.meta.url));
					const [code] = await once(worker, 'exit');
					process.exitCode = code;
				}
			`,
			'worker.mjs': `
				import { value } from './worker-only.mjs';
				console.log(\`WORKER_VALUE=\${value}\`);
			`,
			'worker-only.mjs': 'export const value = "v1";\n',
		});
		const supervisor = startSupervisor(fixture.getPath('entry.mjs'));
		onTestFinish(() => fixture.rm());
		await supervisor.waitForStdout('WORKER_VALUE=v1');
		await supervisor.waitForStdout('Child exited with code 0. Waiting for changes.');

		// Run 2 corrupts the stream and exits 0 without spawning the worker
		fs.writeFileSync(fixture.getPath('corrupt-once'), '');
		fs.writeFileSync(fixture.getPath('worker-only.mjs'), 'export const value = "v2";\n');
		await supervisor.waitForStderr('Dependency reader failed:');
		await waitForOutput(
			() => supervisor.getStdout(),
			output => output.split('Child exited with code 0. Waiting for changes.').length >= 3,
		);

		// worker-only.mjs must remain watched despite Run 2 exiting 0 without observing it
		fs.writeFileSync(fixture.getPath('worker-only.mjs'), 'export const value = "v3";\n');
		await supervisor.waitForStdout('WORKER_VALUE=v3');
		await supervisor.stop();
	}, 20_000);
});
