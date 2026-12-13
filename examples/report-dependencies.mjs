/* global process */

import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { cli } from 'cleye';
// eslint-disable-next-line import-x/extensions -- Package self-import resolves through exports.
import { createIpc, readDependencies } from 'node-watcher-hook/ipc';

const argv = cli({
	name: 'report-dependencies',
	parameters: ['<entry>', '[child arguments...]'],
	strictFlags: true,
	help: {
		description: 'Run a Node entry and print dependency events from node-watcher-hook/register.',
		examples: [
			'report-dependencies ./app.mjs',
			'report-dependencies ./app.mjs -- --app-flag',
		],
	},
});

const { entry, childArguments } = argv._;
const entryPath = path.resolve(entry);
const registerUrl = import.meta.resolve('node-watcher-hook/register');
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

const exit = once(child, 'exit');

for await (const event of readDependencies(ipc.read(child))) {
	const state = event.missing ? 'missing' : 'found';
	const parent = event.parentPath ?? '<entry>';
	console.log(`${state}\t${parent}\t${event.path}`);
}

const [exitCode, signal] = await exit;
process.exitCode = exitCode ?? (signal ? 1 : 0);
