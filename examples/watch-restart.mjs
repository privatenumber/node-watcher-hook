/* global process */

import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { cli } from 'cleye';
import { integer, oneOf } from 'cleye/formats';
// eslint-disable-next-line import-x/extensions -- Package self-import resolves through exports.
import { createIpc, readDependencies } from 'node-watcher-hook/ipc';
// eslint-disable-next-line import-x/extensions -- Package self-import resolves through exports.
import { createFileWatcher } from 'node-watcher-hook/watcher';

const argv = cli({
	name: 'watch-restart',
	parameters: ['<entry>', '[child arguments...]'],
	strictFlags: true,
	flags: {
		debounce: {
			type: integer(),
			default: 100,
			description: 'Batch changes for this many milliseconds',
			placeholder: '<ms>',
		},
		poll: {
			type: integer(),
			description: 'Enable stat polling with the given interval',
			placeholder: '<ms>',
		},
		killSignal: {
			type: oneOf(['SIGTERM', 'SIGINT', 'SIGKILL']),
			default: 'SIGTERM',
			description: 'Signal used to stop the running child before restart',
			placeholder: '<signal>',
		},
		clearScreen: {
			type: Boolean,
			description: 'Clear the terminal before each restart',
		},
	},
	help: {
		description: 'Minimal watch-mode supervisor built with node-watcher-hook.',
		examples: [
			'watch-restart ./app.mjs',
			'watch-restart --poll=500 ./app.mjs -- --app-flag',
		],
	},
});

const { entry, childArguments } = argv._;
const entryPath = path.resolve(entry);
const registerUrl = import.meta.resolve('node-watcher-hook/register');
const watcher = createFileWatcher({
	debounce: argv.flags.debounce,
	poll: argv.flags.poll ?? false,
});

let currentChild;
let restarting = false;
let stopping = false;

watcher.add(entryPath);
const watched = new Set([entryPath]);

const formatExit = (
	exitCode,
	signal,
) => (signal ? `signal ${signal}` : `code ${exitCode ?? 0}`);

const startChild = () => {
	const ipc = createIpc();
	const child = spawn(
		process.execPath,
		[
			'--import',
			registerUrl,
			entryPath,
			...childArguments,
		],
		{
			stdio: ipc.stdio,
			env: {
				...process.env,
				...ipc.env,
			},
		},
	);

	const exit = once(child, 'exit').then(([exitCode, signal]) => ({
		exitCode,
		signal,
	}));
	console.log(`Started ${entryPath} (pid ${child.pid ?? 'unknown'})`);

	const observed = new Set([entryPath]);
	const dependencyReader = (async () => {
		for await (const event of readDependencies(ipc.read(child))) {
			if (stopping) {
				return;
			}
			observed.add(event.path);
			watched.add(event.path);
			watcher.add(event.path);
		}
	})();
	const done = Promise.allSettled([exit, dependencyReader]).then(([result, reader]) => {
		if (stopping) {
			return;
		}
		if (reader.status === 'rejected') {
			console.error('Dependency reader failed:', reader.reason);
		}
		if (result.status === 'rejected') {
			console.error('Child failed:', result.reason);
			return;
		}
		const { exitCode, signal } = result.value;
		if (!restarting && exitCode === 0 && reader.status === 'fulfilled') {
			for (const file of watched) {
				if (!observed.has(file)) {
					watcher.remove(file);
					watched.delete(file);
				}
			}
			// Removing a stale alias can release a watch shared with a live path.
			for (const file of observed) {
				watcher.add(file);
			}
		}
		if (!restarting) {
			console.log(`Child exited with ${formatExit(exitCode, signal)}. Waiting for changes.`);
		}
	});
	currentChild = {
		child,
		done,
	};
};

const stopChild = async () => {
	const childState = currentChild;
	if (!childState) {
		return;
	}

	if (
		childState.child.exitCode === null
		&& childState.child.signalCode === null
	) {
		childState.child.kill(argv.flags.killSignal);
	}

	await childState.done;
	if (currentChild === childState) {
		currentChild = undefined;
	}
};

process.once('SIGINT', () => {
	stopping = true;
	watcher.close();
	process.exitCode = 130;
});

startChild();

for await (const events of watcher) {
	restarting = true;
	if (argv.flags.clearScreen) {
		process.stdout.write('\u001B[2J\u001B[H');
	}

	console.log('Restarting because files changed:');
	for (const event of events) {
		console.log(`  ${event.type}\t${event.path}`);
	}

	await stopChild();
	if (stopping) {
		break;
	}
	restarting = false;
	startChild();
}

stopping = true;
await stopChild();
