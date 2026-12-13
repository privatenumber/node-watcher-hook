export { observeDependencies, type ObserveDependenciesOptions } from './feed.js';
export {
	connectIpc,
	createIpc,
	isDependencyMessage,
	readFrames,
	readDependencies,
	type ChildIpc,
	type DependencyMessage,
	type FrameStream,
	type ParentIpc,
	type ParentIpcOptions,
	type ReadOptions,
} from './ipc.js';
export {
	createFileWatcher,
	type FileWatcher,
	type FileWatcherOptions,
	type WatchEvent,
	type WatchEventType,
	type WatcherStats,
} from './watcher.js';
export type { DependencyEvent } from './types.js';
