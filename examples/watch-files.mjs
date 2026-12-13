/* global process */

import path from 'node:path';
import { cli } from 'cleye';
import { integer } from 'cleye/formats';
// eslint-disable-next-line import-x/extensions -- Package self-import resolves through exports.
import { createFileWatcher } from 'node-watcher-hook/watcher';

const argv = cli({
	name: 'watch-files',
	parameters: ['<files...>'],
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
		directory: {
			type: [String],
			alias: 'd',
			description: 'Also report direct child creates in this directory',
			placeholder: '<path>',
		},
	},
	help: {
		description: 'Watch explicit files with node-watcher-hook/watcher.',
		examples: [
			'watch-files src/index.ts',
			'watch-files --poll=500 --directory=src src/index.ts',
		],
	},
});

const watcher = createFileWatcher({
	debounce: argv.flags.debounce,
	poll: argv.flags.poll ?? false,
});

for (const filePath of argv._.files) {
	watcher.add(path.resolve(filePath));
}

for (const directoryPath of argv.flags.directory ?? []) {
	watcher.watchDirectory(path.resolve(directoryPath));
}

process.once('SIGINT', () => {
	watcher.close();
});

console.log('Watching files. Press Ctrl+C to stop.');

for await (const events of watcher) {
	for (const event of events) {
		const source = event.listed ? 'listed' : 'unlisted';
		console.log(`${event.type}\t${source}\t${event.path}`);
	}
}
