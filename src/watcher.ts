import fs from 'node:fs';
import path from 'node:path';

export type WatchEventType = 'change' | 'create' | 'delete';

export type WatchEvent = {
	path: string;
	realPath: string;
	type: WatchEventType;
	listed: boolean;
};

export type WatcherStats = {
	files: number;
	directories: number;
	handles: number;
	armFailures: {
		path: string;
		error: Error;
	}[];
};

export type FileWatcher = AsyncIterable<WatchEvent[]> & {
	add(filePath: string): void;
	remove(filePath: string): void;
	clear(): void;
	watchDirectory(directoryPath: string): void;
	unwatchDirectory(directoryPath: string): void;
	stats(): WatcherStats;
	close(): void;
	[Symbol.dispose](): void;
	[Symbol.asyncDispose](): Promise<void>;
};

export type FileWatcherOptions = {
	debounce?: number | false;
	poll?: false | number;
	persistent?: boolean;
	signal?: AbortSignal;
};

type FileSnapshot = {
	dev: bigint;
	ino: bigint;
	size: bigint;
	mtimeNs: bigint;
	ctimeNs: bigint;
};

type TrackedFile = {
	// Absolute requested path: the stable identity reported in events
	path: string;

	// Resolved target while the file exists; kept from the last existing state otherwise
	realPath: string;

	// Stat of the resolved target, shared by native and polling notifications
	snapshot?: FileSnapshot;

	// Requested path's final component inside its real parent directory
	entry?: string;

	// Directory entries whose notifications can change this file's state:
	// the entry, the target, or the next missing component of the nearest existing ancestor
	keys: Set<string>;

	// Absolute spellings passed to add() that resolve to this file
	spellings: Set<string>;

	pollListener?: () => void;
};

type DirectoryWatch = {
	path: string;
	handle: fs.FSWatcher;
	files: Set<TrackedFile>;

	// Present while watchDirectory() is active
	unlisted?: {
		// Spelling passed to watchDirectory(), used for unlisted event paths
		path: string;

		// Direct children known to exist, to tell creates from changes and deletes
		names: Set<string>;
	};
};

type PathState = {
	snapshot?: FileSnapshot;
	realPath?: string;
	entry?: string;
	keys: Set<string>;
};

const defaultDebounce = 100;
const defaultPollInterval = 500;

/**
 * Combines two events for the same file within one batch so the
 * batch reports the net effect instead of only the latest event.
 * Returns undefined when the events cancel out.
 */
const mergeEventTypes = (
	queued: WatchEventType,
	incoming: WatchEventType,
): WatchEventType | undefined => {
	if (queued === 'create') {
		// Created then removed within the batch: nothing to report
		return incoming === 'delete' ? undefined : 'create';
	}

	if (queued === 'delete' && incoming === 'create') {
		// Replaced (e.g. delete + recreate): same as an atomic save
		return 'change';
	}

	return incoming;
};

const toError = (
	error: unknown,
) => (
	error instanceof Error
		? error
		: new Error(String(error))
);

const toAbortError = (
	signal: AbortSignal,
) => (
	signal.reason ?? new DOMException('This operation was aborted', 'AbortError')
);

// Any failure (missing, ENOTDIR, ELOOP, EACCES) means the path cannot be watched as a file
const tryRealPath = (
	filePath: string,
) => {
	try {
		return fs.realpathSync.native(filePath);
	} catch {}
};

const realPath = (
	filePath: string,
) => tryRealPath(filePath) ?? path.resolve(filePath);

const takeSnapshot = (
	filePath: string,
): FileSnapshot | undefined => {
	let stats: fs.BigIntStats | undefined;
	try {
		stats = fs.statSync(filePath, {
			bigint: true,
			throwIfNoEntry: false,
		});
	} catch {
		// ENOTDIR, ELOOP, EACCES: unreadable paths count as missing
		return;
	}

	if (!stats) {
		return;
	}

	return {
		dev: stats.dev,
		ino: stats.ino,
		size: stats.size,
		mtimeNs: stats.mtimeNs,
		ctimeNs: stats.ctimeNs,
	};
};

const isSameSnapshot = (
	a: FileSnapshot,
	b: FileSnapshot,
) => (
	a.dev === b.dev
	&& a.ino === b.ino
	&& a.size === b.size
	&& a.mtimeNs === b.mtimeNs
	&& a.ctimeNs === b.ctimeNs
);

const entryExists = (
	filePath: string,
) => {
	try {
		return fs.lstatSync(filePath, { throwIfNoEntry: false }) !== undefined;
	} catch {
		return false;
	}
};

const readDirectoryNames = (
	directoryPath: string,
) => {
	try {
		return new Set(fs.readdirSync(directoryPath));
	} catch {
		// The directory vanished after its watch was armed
		return new Set<string>();
	}
};

/**
 * Returns the entry whose creation brings a missing path closer to existing:
 * the next missing component inside the nearest existing ancestor.
 */
const getAncestorKey = (
	targetPath: string,
) => {
	let child = targetPath;
	let directory = path.dirname(child);
	while (true) {
		const directoryRealPath = tryRealPath(directory);
		if (directoryRealPath) {
			return path.join(directoryRealPath, path.basename(child));
		}

		const parent = path.dirname(directory);
		if (parent === directory) {
			return child;
		}

		child = directory;
		directory = parent;
	}
};

const inspectPath = (
	absolutePath: string,
): PathState => {
	const keys = new Set<string>();
	const parentRealPath = tryRealPath(path.dirname(absolutePath));
	const entry = parentRealPath && path.join(parentRealPath, path.basename(absolutePath));
	if (entry) {
		keys.add(entry);
	}

	const snapshot = takeSnapshot(absolutePath);
	if (snapshot) {
		const resolvedRealPath = realPath(absolutePath);
		keys.add(resolvedRealPath);
		return {
			snapshot,
			realPath: resolvedRealPath,
			entry,
			keys,
		};
	}

	if (entry) {
		// A dangling symlink: also wait for its target to appear
		let linkTarget: string | undefined;
		try {
			linkTarget = fs.readlinkSync(entry);
		} catch {}

		if (linkTarget) {
			keys.add(getAncestorKey(path.resolve(parentRealPath, linkTarget)));
		}
	} else {
		keys.add(getAncestorKey(absolutePath));
	}

	return {
		entry,
		keys,
	};
};

export const createFileWatcher = ({
	debounce = defaultDebounce,
	poll = false,
	persistent = true,
	signal,
}: FileWatcherOptions = {}): FileWatcher => {
	const trackedFiles = new Set<TrackedFile>();
	const filesBySpelling = new Map<string, TrackedFile>();
	const filesByRealPath = new Map<string, TrackedFile>();
	const filesByKey = new Map<string, Set<TrackedFile>>();
	const directoryWatches = new Map<string, DirectoryWatch>();
	const armFailures: WatcherStats['armFailures'] = [];

	// Keyed by event path, so one batch holds at most one event per path
	const queuedEvents = new Map<string, WatchEvent>();

	let debounceTimer: NodeJS.Timeout | undefined;
	let closed = false;
	let failure: unknown;
	let flushRequested = false;
	let waitingConsumer: (() => void) | undefined;
	let iteratorStarted = false;
	let reading = false;

	const wakeConsumer = () => {
		const wake = waitingConsumer;
		if (wake) {
			waitingConsumer = undefined;
			wake();
		}
	};

	const requestFlush = () => {
		if (queuedEvents.size === 0) {
			return;
		}

		flushRequested = true;
		wakeConsumer();
	};

	const cancelDebounce = () => {
		if (debounceTimer) {
			clearTimeout(debounceTimer);
			debounceTimer = undefined;
		}
	};

	const discardQueuedEvents = (
		shouldDiscard: (event: WatchEvent) => boolean,
	) => {
		for (const [eventPath, event] of queuedEvents) {
			if (shouldDiscard(event)) {
				queuedEvents.delete(eventPath);
			}
		}

		if (queuedEvents.size === 0) {
			flushRequested = false;
			cancelDebounce();
		}
	};

	const queueEvent = (
		event: WatchEvent,
	) => {
		if (closed) {
			return;
		}

		const queued = queuedEvents.get(event.path);
		if (queued) {
			const type = mergeEventTypes(queued.type, event.type);
			if (type) {
				queuedEvents.set(event.path, {
					...event,
					type,
				});
			} else {
				queuedEvents.delete(event.path);
			}
		} else {
			queuedEvents.set(event.path, event);
		}

		if (debounce === false) {
			requestFlush();
			return;
		}

		cancelDebounce();
		debounceTimer = setTimeout(() => {
			debounceTimer = undefined;
			requestFlush();
		}, debounce);

		if (!persistent) {
			debounceTimer.unref();
		}
	};

	const closeDirectoryWatch = (
		directoryWatch: DirectoryWatch,
	) => {
		directoryWatches.delete(directoryWatch.path);
		directoryWatch.handle.close();
	};

	const releaseDirectory = (
		directoryPath: string,
		trackedFile: TrackedFile,
	) => {
		const directoryWatch = directoryWatches.get(directoryPath);
		if (!directoryWatch) {
			return;
		}

		directoryWatch.files.delete(trackedFile);
		if (
			directoryWatch.files.size === 0
			&& !directoryWatch.unlisted
		) {
			closeDirectoryWatch(directoryWatch);
		}
	};

	const reportUnlisted = (
		directoryWatch: DirectoryWatch,
		fileName: string,
		emit: boolean,
	) => {
		const { unlisted } = directoryWatch;
		if (!unlisted) {
			return;
		}

		const filePath = path.join(directoryWatch.path, fileName);
		const exists = entryExists(filePath);
		const known = unlisted.names.has(fileName);
		if (!exists && !known) {
			return;
		}

		if (exists) {
			unlisted.names.add(fileName);
		} else {
			unlisted.names.delete(fileName);
		}

		if (!emit) {
			return;
		}

		let type: WatchEventType = 'delete';
		if (exists) {
			type = known ? 'change' : 'create';
		}

		queueEvent({
			path: path.join(unlisted.path, fileName),
			realPath: exists ? realPath(filePath) : filePath,
			type,
			listed: false,
		});
	};

	const handleNamedEvent = (
		directoryWatch: DirectoryWatch,
		fileName: string,
	) => {
		const filePath = path.join(directoryWatch.path, fileName);
		const files = filesByKey.get(filePath);
		let listed = false;
		if (files) {
			// Reconciliation can remove the current file but never adds other files.
			for (const trackedFile of files) {
				reconcile(trackedFile);
				listed ||= trackedFile.entry === filePath || trackedFile.realPath === filePath;
			}
		}

		reportUnlisted(directoryWatch, fileName, !listed);
	};

	// Some platforms omit the file name: reconcile everything this directory affects
	const handleUnnamedEvent = (
		directoryWatch: DirectoryWatch,
	) => {
		const affected = [...directoryWatch.files];
		for (const trackedFile of affected) {
			reconcile(trackedFile);
		}

		const { unlisted } = directoryWatch;
		if (!unlisted) {
			return;
		}

		const currentNames = readDirectoryNames(directoryWatch.path);
		const changedNames = [
			...[...currentNames].filter(name => !unlisted.names.has(name)),
			...[...unlisted.names].filter(name => !currentNames.has(name)),
		];
		for (const name of changedNames) {
			reportUnlisted(directoryWatch, name, true);
		}
	};

	const ensureDirectoryWatch = (
		directoryPath: string,
	) => {
		const existing = directoryWatches.get(directoryPath);
		if (existing) {
			return existing;
		}

		try {
			const identity = takeSnapshot(directoryPath);
			const directoryWatch: DirectoryWatch = {
				path: directoryPath,
				handle: fs.watch(
					directoryPath,
					{ persistent },
					(_eventType, fileName) => {
						// Ignore callbacks from a handle that was replaced or released
						if (closed || directoryWatches.get(directoryPath) !== directoryWatch) {
							return;
						}

						// macOS can name the directory itself instead of its deleted children.
						if (!fileName || fileName === path.basename(directoryPath)) {
							const current = takeSnapshot(directoryPath);
							if (!current || current.dev !== identity?.dev || current.ino !== identity.ino) {
								closeDirectoryWatch(directoryWatch);
								if (current) {
									const replacement = ensureDirectoryWatch(directoryPath);
									if (replacement) {
										replacement.files = directoryWatch.files;
										replacement.unlisted = directoryWatch.unlisted;
									}
								}
								handleUnnamedEvent(directoryWatch);
								return;
							}
						}

						if (fileName) {
							handleNamedEvent(directoryWatch, fileName.toString());
						} else {
							handleUnnamedEvent(directoryWatch);
						}
					},
				),
				files: new Set(),
			};
			directoryWatch.handle.on('error', (error) => {
				if (closed || directoryWatches.get(directoryPath) !== directoryWatch) {
					return;
				}

				armFailures.push({
					path: directoryPath,
					error,
				});
				closeDirectoryWatch(directoryWatch);

				// Re-home files whose directory disappeared. Files whose directory
				// still exists keep their keys and are not re-armed, so a handle that
				// keeps failing cannot loop.
				for (const trackedFile of directoryWatch.files) {
					reconcile(trackedFile);
				}
			});
			directoryWatches.set(directoryPath, directoryWatch);
			return directoryWatch;
		} catch (error) {
			armFailures.push({
				path: directoryPath,
				error: toError(error),
			});
		}
	};

	/**
	 * Moves a file to new keys and returns whether a directory was added.
	 * Only added directories are armed, so an arm failure is recorded once
	 * per key change instead of on every notification.
	 */
	const setKeys = (
		trackedFile: TrackedFile,
		keys: Set<string>,
	) => {
		const previousKeys = trackedFile.keys;
		trackedFile.keys = keys;

		for (const key of previousKeys) {
			if (!keys.has(key)) {
				const files = filesByKey.get(key);
				files?.delete(trackedFile);
				if (files?.size === 0) {
					filesByKey.delete(key);
				}
			}
		}

		for (const key of keys) {
			if (!previousKeys.has(key)) {
				let files = filesByKey.get(key);
				if (!files) {
					files = new Set();
					filesByKey.set(key, files);
				}
				files.add(trackedFile);
			}
		}

		const previousDirectories = new Set([...previousKeys].map(key => path.dirname(key)));
		const directories = new Set([...keys].map(key => path.dirname(key)));
		let added = false;
		for (const directory of directories) {
			if (!previousDirectories.has(directory)) {
				ensureDirectoryWatch(directory)?.files.add(trackedFile);
				added = true;
			}
		}

		for (const directory of previousDirectories) {
			if (!directories.has(directory)) {
				releaseDirectory(directory, trackedFile);
			}
		}

		return added;
	};

	const applyState = (
		trackedFile: TrackedFile,
		state: PathState,
	) => {
		trackedFile.snapshot = state.snapshot;
		trackedFile.entry = state.entry;
		if (state.realPath && state.realPath !== trackedFile.realPath) {
			if (filesByRealPath.get(trackedFile.realPath) === trackedFile) {
				filesByRealPath.delete(trackedFile.realPath);
			}
			trackedFile.realPath = state.realPath;
		}

		if (state.realPath && !filesByRealPath.has(state.realPath)) {
			filesByRealPath.set(state.realPath, trackedFile);
		}

		return setKeys(trackedFile, state.keys);
	};

	/**
	 * The single path for every notification (named, unnamed, polling, re-home):
	 * compares the current state with the stored snapshot and emits at most one event.
	 */
	const reconcile = (
		trackedFile: TrackedFile,
	) => {
		while (!closed && trackedFiles.has(trackedFile)) {
			const previous = trackedFile.snapshot;
			const previousRealPath = trackedFile.realPath;
			const state = inspectPath(trackedFile.path);
			const armed = applyState(trackedFile, state);
			const { snapshot } = state;

			if (previous && !snapshot) {
				queueEvent({
					path: trackedFile.path,
					realPath: previousRealPath,
					type: 'delete',
					listed: true,
				});
			} else if (snapshot && (
				!previous
				|| trackedFile.realPath !== previousRealPath
				|| !isSameSnapshot(previous, snapshot)
			)) {
				queueEvent({
					path: trackedFile.path,
					realPath: trackedFile.realPath,
					type: previous ? 'change' : 'create',
					listed: true,
				});
			}

			// The next missing component may have been created before the new
			// ancestor watch was armed: check again until the state is stable
			if (snapshot || !armed) {
				return;
			}
		}
	};

	const watchFileWithPolling = (
		trackedFile: TrackedFile,
	) => {
		if (poll === false) {
			return;
		}

		// fs.watchFile() stats the requested path, so it follows retargeted symlinks
		const listener = () => {
			reconcile(trackedFile);
		};
		fs.watchFile(
			trackedFile.path,
			{
				interval: poll || defaultPollInterval,
				persistent,
			},
			listener,
		);
		trackedFile.pollListener = listener;
	};

	const forgetTrackedFile = (
		trackedFile: TrackedFile,
	) => {
		setKeys(trackedFile, new Set());
		trackedFiles.delete(trackedFile);
		for (const spelling of trackedFile.spellings) {
			filesBySpelling.delete(spelling);
		}
		if (filesByRealPath.get(trackedFile.realPath) === trackedFile) {
			filesByRealPath.delete(trackedFile.realPath);
		}

		if (trackedFile.pollListener) {
			fs.unwatchFile(trackedFile.path, trackedFile.pollListener);
			trackedFile.pollListener = undefined;
		}
	};

	const findTrackedFile = (
		filePath: string,
	) => {
		const absolutePath = path.resolve(filePath);
		return filesBySpelling.get(absolutePath) ?? filesByRealPath.get(realPath(absolutePath));
	};

	const addFile = (
		filePath: string,
	) => {
		if (closed) {
			return;
		}

		const absolutePath = path.resolve(filePath);
		if (filesBySpelling.has(absolutePath)) {
			return;
		}

		const state = inspectPath(absolutePath);
		const existing = state.realPath && filesByRealPath.get(state.realPath);
		if (existing) {
			existing.spellings.add(absolutePath);
			filesBySpelling.set(absolutePath, existing);
			return;
		}

		const trackedFile: TrackedFile = {
			path: absolutePath,
			realPath: state.realPath ?? absolutePath,
			keys: new Set(),
			spellings: new Set([absolutePath]),
		};
		trackedFiles.add(trackedFile);
		filesBySpelling.set(absolutePath, trackedFile);
		applyState(trackedFile, state);
		watchFileWithPolling(trackedFile);
	};

	const stop = () => {
		if (closed) {
			return;
		}

		closed = true;
		signal?.removeEventListener('abort', abort);
		cancelDebounce();
		for (const directoryWatch of directoryWatches.values()) {
			directoryWatch.handle.close();
		}
		for (const trackedFile of trackedFiles) {
			if (trackedFile.pollListener) {
				fs.unwatchFile(trackedFile.path, trackedFile.pollListener);
			}
		}
		directoryWatches.clear();
		trackedFiles.clear();
		filesBySpelling.clear();
		filesByRealPath.clear();
		filesByKey.clear();
		queuedEvents.clear();
		wakeConsumer();
	};

	const fail = (
		error: unknown,
	) => {
		if (closed) {
			return;
		}

		failure = error;
		stop();
	};

	const abort = () => {
		if (signal) {
			fail(toAbortError(signal));
		}
	};

	if (signal?.aborted) {
		failure = toAbortError(signal);
		closed = true;
	} else {
		signal?.addEventListener('abort', abort, { once: true });
	}

	const waitForWake = () => new Promise<void>((resolve) => {
		waitingConsumer = resolve;
	});

	const read = async (): Promise<IteratorResult<WatchEvent[]>> => {
		while (true) {
			if (failure) {
				const error = failure;
				failure = undefined;
				throw error;
			}

			if (flushRequested && queuedEvents.size > 0) {
				flushRequested = false;
				const events = [...queuedEvents.values()];
				queuedEvents.clear();
				return {
					done: false,
					value: events,
				};
			}

			if (closed) {
				return {
					done: true,
					value: undefined,
				};
			}

			await waitForWake();
		}
	};

	const next = async (): Promise<IteratorResult<WatchEvent[]>> => {
		// One waiter slot: a second read would replace the first and leave it pending
		if (reading) {
			throw new Error('File watcher iterator does not support concurrent next() calls');
		}

		reading = true;
		try {
			return await read();
		} finally {
			reading = false;
		}
	};

	const watcher: FileWatcher = {
		add: addFile,

		remove: (filePath) => {
			const trackedFile = findTrackedFile(filePath);
			if (trackedFile) {
				forgetTrackedFile(trackedFile);
				discardQueuedEvents(event => event.listed && event.path === trackedFile.path);
			}
		},

		// Resets the graph: events queued for the previous graph are discarded
		clear: () => {
			for (const trackedFile of trackedFiles) {
				forgetTrackedFile(trackedFile);
			}
			discardQueuedEvents(() => true);
		},

		watchDirectory: (directoryPath) => {
			if (closed) {
				return;
			}

			const directoryWatch = ensureDirectoryWatch(realPath(directoryPath));
			if (directoryWatch && !directoryWatch.unlisted) {
				// Read after arming, so a child created in between is not missed
				directoryWatch.unlisted = {
					path: path.resolve(directoryPath),
					names: readDirectoryNames(directoryWatch.path),
				};
			}
		},

		unwatchDirectory: (directoryPath) => {
			const directoryWatch = directoryWatches.get(realPath(directoryPath));
			const unlisted = directoryWatch?.unlisted;
			if (!directoryWatch || !unlisted) {
				return;
			}

			directoryWatch.unlisted = undefined;
			discardQueuedEvents(event => (
				!event.listed
				&& path.dirname(event.path) === unlisted.path
			));
			if (directoryWatch.files.size === 0) {
				closeDirectoryWatch(directoryWatch);
			}
		},

		stats: () => ({
			files: trackedFiles.size,
			directories: directoryWatches.size,
			handles: directoryWatches.size + (poll === false ? 0 : trackedFiles.size),
			armFailures: [...armFailures],
		}),

		close: stop,

		[Symbol.asyncIterator]: () => {
			if (iteratorStarted) {
				throw new Error('File watcher async iterator can only be consumed once');
			}
			iteratorStarted = true;

			return {
				next,
				return: async () => {
					stop();
					return {
						done: true,
						value: undefined,
					};
				},
			};
		},

	} as FileWatcher;

	if (Symbol.dispose) {
		watcher[Symbol.dispose] = stop;
	}

	if (Symbol.asyncDispose) {
		watcher[Symbol.asyncDispose] = async () => {
			stop();
		};
	}

	return watcher;
};
