/* global process */

/**
 * Opt-in stress harness. Not part of `pnpm test`.
 *
 * Run after `pnpm build` (package self-imports resolve through `exports` to `dist/`):
 *   node --expose-gc tests/stress.mjs
 *
 * Environment:
 *   FILES=10000        files in the file-list phase (max 100000)
 *   DIRS=500           directories for those files (max 500)
 *   RESTARTS=1000      sequential child launches
 *   GRAPH_PHASE=50     restarts per fixed/rotating graph phase
 *   BURSTS=50          atomic rename bursts
 *   BURST_FILES=20     unique files renamed per burst
 *   DEBOUNCE=100       watcher debounce in the burst phase (ms)
 *   TIMEOUT=10000      bound for each child lifetime, IPC read and batch wait (ms)
 */

import fs from 'node:fs';
import fsPromises from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { syncBuiltinESMExports } from 'node:module';
import { performance } from 'node:perf_hooks';
import { text } from 'node:stream/consumers';
import { setImmediate as nextTurn, setTimeout as delay } from 'node:timers/promises';

const readInteger = (
	name,
	defaultValue,
	max = Number.MAX_SAFE_INTEGER,
) => {
	const raw = process.env[name];
	const value = raw === undefined ? defaultValue : Number(raw);
	if (!Number.isInteger(value) || value < 1 || value > max) {
		throw new Error(`${name} must be an integer from 1 to ${max}, received ${JSON.stringify(raw)}`);
	}
	return value;
};

const config = {
	files: readInteger('FILES', 10_000, 100_000),
	directories: readInteger('DIRS', 500, 500),
	restarts: readInteger('RESTARTS', 1000),
	graphPhase: readInteger('GRAPH_PHASE', 50),
	bursts: readInteger('BURSTS', 50),
	burstFiles: readInteger('BURST_FILES', 20),
	debounce: readInteger('DEBOUNCE', 100),
	timeout: readInteger('TIMEOUT', 10_000),
};

if (typeof globalThis.gc !== 'function') {
	throw new TypeError('Run with --expose-gc: node --expose-gc tests/stress.mjs');
}

// Track live FSWatcher instances. The watcher calls fs.watch() through the
// node:fs default export, so this must be patched before it is imported.
const liveWatchers = new Set();
const originalWatch = fs.watch;
fs.watch = (...args) => {
	const handle = originalWatch(...args);
	liveWatchers.add(handle);
	handle.once('close', () => liveWatchers.delete(handle));
	return handle;
};
syncBuiltinESMExports();

// eslint-disable-next-line import-x/extensions -- Package self-import resolves through exports.
const { createIpc, readDependencies } = await import('node-watcher-hook/ipc');
// eslint-disable-next-line import-x/extensions -- Package self-import resolves through exports.
const { createFileWatcher } = await import('node-watcher-hook/watcher');
const registerUrl = import.meta.resolve('node-watcher-hook/register');

const checkpoints = [];
const startTime = performance.now();
const startCpu = process.cpuUsage();

const checkpoint = (label) => {
	globalThis.gc();
	const memory = process.memoryUsage();
	const cpu = process.cpuUsage(startCpu);
	checkpoints.push({
		label,
		elapsedMs: Math.round(performance.now() - startTime),
		cpuUserMs: Math.round(cpu.user / 1000),
		cpuSystemMs: Math.round(cpu.system / 1000),
		rssMb: Number((memory.rss / 1024 / 1024).toFixed(1)),
		heapUsedMb: Number((memory.heapUsed / 1024 / 1024).toFixed(1)),
	});
};

const percentile = (
	sortedValues,
	fraction,
) => sortedValues[Math.min(sortedValues.length - 1, Math.ceil(sortedValues.length * fraction) - 1)];

// FSWatcher emits 'close' on a later tick, so yield before counting
const assertLiveWatchers = async (
	watcher,
	label,
) => {
	await nextTurn();
	const { handles, armFailures } = watcher.stats();
	assert.deepEqual(armFailures, [], `${label}: arm failures`);
	assert.equal(liveWatchers.size, handles, `${label}: live FSWatchers match stats().handles`);
	for (const handle of liveWatchers) {
		assert.equal(handle.listenerCount('change'), 1, `${label}: one change listener per FSWatcher`);
		assert.equal(handle.listenerCount('error'), 1, `${label}: one error listener per FSWatcher`);
	}
};

const assertClosed = async (label) => {
	await nextTurn();
	assert.equal(liveWatchers.size, 0, `${label}: no FSWatchers left after close()`);
};

const writeInChunks = async (
	filePaths,
	content,
) => {
	const chunkSize = 256;
	for (let index = 0; index < filePaths.length; index += chunkSize) {
		await Promise.all(
			filePaths
				.slice(index, index + chunkSize)
				.map(filePath => fsPromises.writeFile(filePath, content)),
		);
	}
};

/**
 * Phase 1: track many files across bounded directories, adding each twice.
 */
const testFileList = async (root) => {
	const directoryCount = Math.min(config.directories, config.files);
	const directories = Array.from({ length: directoryCount }, (_, index) => path.join(root, 'files', `d${index}`));
	await Promise.all(directories.map(directory => fsPromises.mkdir(directory, { recursive: true })));
	const filePaths = Array.from({ length: config.files }, (_, index) => path.join(directories[index % directoryCount], `f${index}.js`));
	await writeInChunks(filePaths, 'export {};\n');
	checkpoint('files: created');

	const watcher = createFileWatcher({ persistent: false });
	try {
		const firstStart = performance.now();
		for (const filePath of filePaths) {
			watcher.add(filePath);
		}
		const firstAddMs = performance.now() - firstStart;
		checkpoint('files: first add');

		const secondStart = performance.now();
		for (const filePath of filePaths) {
			watcher.add(filePath);
		}
		const secondAddMs = performance.now() - secondStart;
		checkpoint('files: second add');

		const stats = watcher.stats();
		assert.equal(stats.files, config.files, 'files: stats().files after adding twice');
		assert.equal(stats.directories, directoryCount, 'files: one directory watch per directory');
		assert.equal(stats.handles, directoryCount, 'files: handles bounded by directories');
		assert.ok(liveWatchers.size > 0, 'files: fs.watch instrumentation observed handles');
		await assertLiveWatchers(watcher, 'files');

		console.log(`files: ${config.files} files in ${directoryCount} dirs, first add ${firstAddMs.toFixed(1)}ms, second add ${secondAddMs.toFixed(1)}ms`);
	} finally {
		watcher.close();
	}
	await assertClosed('files');
	await fsPromises.rm(path.join(root, 'files'), {
		recursive: true,
		force: true,
	});
	checkpoint('files: closed');
};

/**
 * Phase 2: sequential real child launches reporting dependencies over IPC.
 */
const dependencyCount = 8;
const dependencyDirectoryCount = 4;

const createGraphFixtures = async (root) => {
	const graphDirectory = path.join(root, 'graph');
	const entryPath = path.join(graphDirectory, 'entry.mjs');
	const dependencyPaths = Array.from(
		{ length: dependencyCount },
		(_, index) => path.join(graphDirectory, `d${index % dependencyDirectoryCount}`, `dep-${index}.mjs`),
	);

	await Promise.all(
		Array.from(
			{ length: dependencyDirectoryCount },
			(_, index) => fsPromises.mkdir(path.join(graphDirectory, `d${index}`), { recursive: true }),
		),
	);
	await Promise.all([
		fsPromises.writeFile(
			entryPath,
			[
				'import { pathToFileURL } from \'node:url\';',
				'await Promise.all(process.argv.slice(2).map(filePath => import(pathToFileURL(filePath).href)));',
				'',
			].join('\n'),
		),
		...dependencyPaths.map((dependencyPath, index) => fsPromises.writeFile(dependencyPath, `export default ${index};\n`)),
	]);

	return {
		entryPath,
		dependencyPaths,
	};
};

// Alternate between a fixed graph and a graph that rotates every restart
const selectGraph = (
	dependencyPaths,
	restart,
) => {
	const isRotating = Math.floor(restart / config.graphPhase) % 2 === 1;
	const offset = isRotating ? restart % dependencyCount : 0;
	return [
		dependencyPaths[offset],
		dependencyPaths[(offset + 1) % dependencyCount],
	];
};

const runChild = async (
	entryPath,
	graph,
) => {
	const ipc = createIpc({
		stdio: [
			'ignore',
			'ignore',
			'pipe',
		],
	});
	const child = spawn(
		process.execPath,
		[
			'--import',
			registerUrl,
			entryPath,
			...graph,
		],
		{
			stdio: ipc.stdio,
			env: {
				...process.env,
				...ipc.env,
			},
			timeout: config.timeout,
			killSignal: 'SIGKILL',
		},
	);

	try {
		const closed = once(child, 'close');
		const stderr = text(child.stderr);
		const readSignal = AbortSignal.timeout(config.timeout);

		// Consume dependencies while the child runs
		const dependencies = (async () => {
			const paths = new Set();
			for await (const event of readDependencies(ipc.read(child, { signal: readSignal }))) {
				paths.add(event.path);
			}
			return paths;
		})();

		const [[exitCode, signal], reported, errorOutput] = await Promise.all([
			closed,
			dependencies,
			stderr,
		]);
		assert.equal(exitCode, 0, `child exited with ${signal ?? exitCode}: ${errorOutput}`);
		return reported;
	} finally {
		if (child.exitCode === null && child.signalCode === null) {
			child.kill('SIGKILL');
			await once(child, 'close');
		}
	}
};

const testRestarts = async (root) => {
	const { entryPath, dependencyPaths } = await createGraphFixtures(root);
	const graphDirectory = path.join(root, 'graph');
	// A worker inherits --import and forwards its dependency through the main-thread writer.
	const workerEntry = path.join(graphDirectory, 'worker-entry.mjs');
	await fsPromises.writeFile(workerEntry, `
		import { Worker } from 'node:worker_threads';
		new Worker(process.argv[2]);
	`);
	const workerGraph = await runChild(workerEntry, [dependencyPaths[0]]);
	assert.ok(workerGraph.has(workerEntry));
	assert.ok(workerGraph.has(dependencyPaths[0]));

	const watcher = createFileWatcher({ persistent: false });
	const childDurations = [];
	let current = new Set();
	let maxFiles = 0;
	let maxHandles = 0;

	checkpoint('restarts: start');
	try {
		for (let restart = 0; restart < config.restarts; restart += 1) {
			const graph = selectGraph(dependencyPaths, restart);
			const childStart = performance.now();
			const reported = await runChild(entryPath, graph);
			childDurations.push(performance.now() - childStart);

			const next = new Set([...reported].filter(filePath => filePath.startsWith(graphDirectory)));
			assert.deepEqual(
				[...next].sort(),
				[entryPath, ...graph].sort(),
				`restart ${restart}: reported dependency set`,
			);

			// Add before remove so shared files and directories never lose their watch
			for (const filePath of next) {
				watcher.add(filePath);
			}
			for (const filePath of current) {
				if (!next.has(filePath)) {
					watcher.remove(filePath);
				}
			}
			current = next;

			const stats = watcher.stats();
			const expectedDirectories = new Set([...next].map(filePath => path.dirname(filePath)));
			assert.equal(stats.files, next.size, `restart ${restart}: tracked files`);
			assert.equal(stats.handles, expectedDirectories.size, `restart ${restart}: handles`);
			await assertLiveWatchers(watcher, `restart ${restart}`);
			maxFiles = Math.max(maxFiles, stats.files);
			maxHandles = Math.max(maxHandles, stats.handles);

			if ((restart + 1) % 100 === 0) {
				checkpoint(`restarts: ${restart + 1}`);
			}
		}
	} finally {
		watcher.close();
	}
	await assertClosed('restarts');
	checkpoint('restarts: closed');

	const sorted = childDurations.slice().sort((a, b) => a - b);
	console.log(`restarts: ${config.restarts} children, lifetime p50 ${percentile(sorted, 0.5).toFixed(1)}ms p95 ${percentile(sorted, 0.95).toFixed(1)}ms p99 ${percentile(sorted, 0.99).toFixed(1)}ms, max files ${maxFiles}, max handles ${maxHandles}`);
};

/**
 * Phase 3: atomic rename bursts with unique paths per burst.
 */
const testBursts = async (root) => {
	const burstDirectory = path.join(root, 'bursts');
	await fsPromises.mkdir(burstDirectory);

	// Keeps one FSWatcher alive across bursts so stale events can surface
	const sentinelPath = path.join(burstDirectory, 'sentinel.txt');
	await fsPromises.writeFile(sentinelPath, 'sentinel\n');

	const watcher = createFileWatcher({
		debounce: config.debounce,
		persistent: false,
	});
	const iterator = watcher[Symbol.asyncIterator]();

	// The watcher supports one outstanding next(); keep it across timeouts
	let pending;
	const takeBatch = async (timeout) => {
		pending ??= iterator.next();
		const controller = new AbortController();
		const timedOut = Symbol('timeout');
		try {
			const result = await Promise.race([
				pending,
				delay(timeout, timedOut, { signal: controller.signal }),
			]);
			if (result === timedOut) {
				return;
			}
			pending = undefined;
			assert.equal(result.done, false, 'bursts: watcher ended early');
			return result.value;
		} finally {
			controller.abort();
		}
	};

	const completedPaths = new Set();
	const assertNoStale = (
		batch,
		label,
	) => {
		for (const event of batch) {
			assert.ok(!completedPaths.has(event.path), `${label}: stale event for completed path ${event.path} (${event.type})`);
		}
	};

	const settleMs = config.debounce * 2 + 100;
	const latencies = [];
	let previousPaths = [];

	checkpoint('bursts: start');
	try {
		watcher.add(sentinelPath);

		for (let burst = 0; burst < config.bursts; burst += 1) {
			const label = `burst ${burst}`;
			const targetPaths = Array.from({ length: config.burstFiles }, (_, index) => path.join(burstDirectory, `b${burst}-f${index}.txt`));
			const targetSet = new Set(targetPaths);
			await writeInChunks(targetPaths, 'initial\n');
			for (const targetPath of targetPaths) {
				watcher.add(targetPath);
			}

			// Drain creation echoes before timing
			while (true) {
				const batch = await takeBatch(settleMs);
				if (!batch) {
					break;
				}
				assertNoStale(batch, `${label} settle`);
				for (const event of batch) {
					assert.ok(targetSet.has(event.path), `${label} settle: unexpected event ${event.type} ${event.path}`);
				}
			}

			const finalContent = `burst ${burst}\n`;
			for (const [index, targetPath] of targetPaths.entries()) {
				const temporaryPath = path.join(burstDirectory, `.tmp-b${burst}-f${index}`);
				await fsPromises.writeFile(temporaryPath, finalContent);
				await fsPromises.rename(temporaryPath, targetPath);
			}
			const renamedAt = performance.now();

			const delivered = new Set();
			while (delivered.size < targetSet.size) {
				const batch = await takeBatch(config.timeout);
				assert.ok(batch, `${label}: timed out with ${delivered.size}/${targetSet.size} paths delivered`);
				assertNoStale(batch, label);
				for (const event of batch) {
					assert.ok(targetSet.has(event.path), `${label}: unexpected event ${event.type} ${event.path}`);
					assert.ok(!delivered.has(event.path), `${label}: duplicate delivery for ${event.path}`);
					assert.equal(event.type, 'change', `${label}: atomic rename type for ${event.path}`);
					delivered.add(event.path);
				}
			}
			latencies.push(performance.now() - renamedAt);

			const contents = await Promise.all(targetPaths.map(targetPath => fsPromises.readFile(targetPath, 'utf8')));
			assert.deepEqual(new Set(contents), new Set([finalContent]), `${label}: final content`);

			// Keep the previous burst tracked until now so late duplicates surface as stale
			for (const previousPath of previousPaths) {
				watcher.remove(previousPath);
			}
			await Promise.all(previousPaths.map(previousPath => fsPromises.rm(previousPath)));
			for (const targetPath of targetPaths) {
				completedPaths.add(targetPath);
			}
			previousPaths = targetPaths;

			const stats = watcher.stats();
			assert.equal(stats.files, 1 + config.burstFiles, `${label}: sentinel and current burst tracked`);
			assert.equal(stats.handles, 1, `${label}: handles`);
			await assertLiveWatchers(watcher, label);
		}

		// Quiet window after the last burst: no late batch may arrive
		const lateBatch = await takeBatch(settleMs);
		assert.equal(lateBatch, undefined, `bursts: late batch ${JSON.stringify(lateBatch)}`);
	} finally {
		watcher.close();
		await pending;
	}
	await assertClosed('bursts');
	checkpoint('bursts: closed');

	const sorted = latencies.slice().sort((a, b) => a - b);
	console.log(`bursts: ${config.bursts} x ${config.burstFiles} renames, debounce ${config.debounce}ms, rename-to-batch p50 ${percentile(sorted, 0.5).toFixed(1)}ms p95 ${percentile(sorted, 0.95).toFixed(1)}ms p99 ${percentile(sorted, 0.99).toFixed(1)}ms`);
};

const root = await fsPromises.realpath(await fsPromises.mkdtemp(path.join(os.tmpdir(), 'node-watcher-hook-stress-')));
console.log('config:', config);
checkpoint('start');
try {
	await testFileList(root);
	await testRestarts(root);
	await testBursts(root);
} finally {
	await fsPromises.rm(root, {
		recursive: true,
		force: true,
	});
	console.table(checkpoints);
}

console.log('stress tests passed');
