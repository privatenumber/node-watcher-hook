# node-watcher-hook

Watch mode building blocks for tools that implement a runtime on top of Node, such as [tsx](https://github.com/privatenumber/tsx) and mdeval.

If your CLI runs user code through Node, you can build `--watch` from three independent pieces:

- `node-watcher-hook/register` reports file resolutions that pass through Node's module hook.
- `node-watcher-hook/ipc` streams those dependency events from the child process to a parent supervisor over an inherited file descriptor.
- `node-watcher-hook/watcher` watches that explicit file list, surviving atomic saves, delete + recreate, symlinks, and files that do not exist yet.

**Not a general-purpose file watcher.** If you just want to watch a directory or glob, use [chokidar](https://github.com/paulmillr/chokidar) or [@parcel/watcher](https://github.com/parcel-bundler/watcher) instead. See the [FAQ](#faq) for why.

## Install

```sh
pnpm add node-watcher-hook
```

## Examples

The [`examples`](./examples) folder contains runnable scripts that self-import this package by name:

- `watch-files.mjs` watches explicit file paths.
- `report-dependencies.mjs` prints dependency events from a child process.
- `watch-restart.mjs` implements a minimal watch-mode supervisor.

Run `pnpm build` before running examples because package self-imports resolve through `exports` to `dist/`.

All package entry points support both ESM `import` and CommonJS `require()`.

## Register the dependency hook

For tools that do not already own Node hooks, use the side-effect register entry:

```sh
node --import node-watcher-hook/register app.mjs
```

It reports resolved file dependencies to the inherited fd configured by `createIpc()`.

Programmatic usage:

```ts
import { observeDependencies } from 'node-watcher-hook'

const stop = observeDependencies((event) => {
    console.log(event.path, 'imported by', event.parentPath)
})

// later
stop()
```

`observeDependencies()` requires `node:module.registerHooks` (Node 22.15 on the 22.x line, 23.5 on the 23.x line, or later majors). The watcher and IPC helpers support Node 18 and later.

Register before loading the entry point. A resolution event tells you which path Node resolved, not whether evaluation succeeded. The same file can have multiple importers. Add inputs read with `fs` separately, and filter out the tool's own dependencies in the consumer.

On a failed path resolution, `missing: true` identifies a candidate, not every path the resolver tried. For example, `require('./x')` can report `x` even though creating `x.js` would fix the error. Add extension, index, or alias candidates according to your runtime's resolution rules.

If your tool already owns Node hooks, call `connectIpc()` from those hooks instead of using `node-watcher-hook/register`.

## Stream dependencies from a child process

```ts
import { spawn } from 'node:child_process'
import { createIpc, readDependencies } from 'node-watcher-hook/ipc'

const ipc = createIpc()

const child = spawn(process.execPath, ['--import', 'node-watcher-hook/register', 'app.ts'], {
    stdio: ipc.stdio,
    env: {
        ...process.env,
        ...ipc.env
    }
})

for await (const event of readDependencies(ipc.read(child))) {
    console.log(event.path, event.parentPath)
}
```

Start consuming `ipc.read(child)` immediately. Waiting for the child to exit before reading can deadlock a synchronous sender. The iterator yields messages with a string `type`.

Use one writer per child. Concurrent writes from worker threads or loader hooks can interleave and corrupt the dependency stream. `node-watcher-hook/register` observes the main thread and forwards observations from worker threads that inherit the preload flag through a `BroadcastChannel` to the single main-thread writer. If you call `connectIpc()` directly instead of using `node-watcher-hook/register`, forward worker observations over a `MessagePort` or `BroadcastChannel` to the thread that calls `send()`.

Use one reader per channel. Ending iteration closes the channel. The reader rejects empty, oversized, truncated, or invalid JSON frames with `ERR_NODE_WATCHER_HOOK_IPC_FRAME`. Keep the previous dependency graph if reading fails.

`send()` writes synchronously and can block until the reader catches up. It skips messages that cannot be serialized or exceed 16 MiB of UTF-8 JSON. A write failure disables that sender. A clean process exit does not prove that all messages arrived.

In the child process, send dependency messages from your existing hooks:

```ts
import { connectIpc } from 'node-watcher-hook/ipc'

const parent = connectIpc()

parent?.send({
    type: 'dependency',
    path: '/absolute/path/to/dependency.ts',
    parentPath: '/absolute/path/to/importer.ts'
})
```

`connectIpc()` returns `undefined` when there is no safe parent channel.

Set `NODE_WATCHER_HOOK_DEBUG=1` to print diagnostics when `connectIpc()` refuses a channel, `send()` fails, or `ParentIpc.read()` drops a raw frame that is not an IPC message.

## Watch an explicit file list

```ts
import { createFileWatcher } from 'node-watcher-hook/watcher'

const watcher = createFileWatcher()

watcher.add('/absolute/path/to/file.ts')

for await (const events of watcher) {
    for (const event of events) {
        console.log(event.type, event.path)
    }
}
```

The watcher uses parent-directory `fs.watch` handles plus an in-process file filter. It is designed for the dependency-tracking shape where you already have a list of files and do not need directory discovery.

```ts
const watcher = createFileWatcher({
    debounce: 100,
    poll: false,
    persistent: true,
    signal
})

watcher.add(filePath)
watcher.remove(filePath)
watcher.clear()
watcher.watchDirectory(directoryPath)
watcher.unwatchDirectory(directoryPath)
watcher.stats()
watcher.close()
```

`createFileWatcher()` is a single-consumer `AsyncIterable<WatchEvent[]>`. Await each batch before requesting the next. Breaking out of the loop closes the watcher. `clear()` removes listed files and discards queued events. Use `unwatchDirectory()` to stop directory discovery.

`watchDirectory()` reads the directory's initial names and reports direct child creates, changes, and deletes as `listed: false`. Files added with `add()` report as `listed: true`. Polling supplements native notifications for listed files only.

Use polling when the host filesystem does not deliver events, such as Docker on Windows/WSL2 shared filesystems:

```ts
const watcher = createFileWatcher({ poll: 500 })

for await (const events of watcher) {
    console.log(events)
}
```

### Update the watched files after a run

Keep the entry point watched, even if the first run fails. Add dependencies as they arrive and collect their paths in a set for that run. When a run succeeds and its dependency stream has ended, remove paths that no longer appear in the set. For multiple entry points, remove a path only when no entry point needs it.

If the child crashes, the stream fails, or you interrupt the run, keep the previous paths and the new ones. An incomplete graph can omit the file you need to edit to recover. The [restart example](./examples/watch-restart.mjs) retires stale paths only after a clean exit and a complete dependency stream. For long-running children, use a readiness signal from the application if you need to retire paths before exit.

This replacement strategy assumes a fresh module graph. If you reuse a process, Node can serve cached modules without calling the load hook again. Keep their dependency edges until you know they are obsolete.

## Event shape

```ts
type WatchEvent = {
    path: string
    realPath: string
    type: 'change' | 'create' | 'delete'
    listed: boolean
}

type DependencyEvent = {
    path: string
    parentPath?: string
    missing?: true
}
```

- For a listed file, `path` is the absolute path first added. `realPath` identifies its target, or the last known target on deletion. Adding another spelling of the same target does not create an independent watch. Remove and re-add paths if those aliases need to diverge.
- For a dependency, `path` is the resolved path or a missing candidate.
- `parentPath` is the importer path when known.
- `missing: true` marks a not-found candidate.

Atomic saves that replace a tracked file report as `change`.

Each batch reports at most one event per file: the net effect of what happened during the debounce window. A file created then modified reports `create`, deleted then recreated reports `change`, and created then deleted reports nothing.

`readDependencies()` normalizes dependency `path` and `parentPath` values at the parent boundary. It accepts absolute paths and `file:` URLs, strips URL query/hash via `fileURLToPath()`, and drops non-file values such as built-ins, `data:` URLs, and bare specifiers.

## Design notes

- The watcher reports arm failures in `stats()` instead of silently swallowing them.
- The watcher defaults to `persistent: true`, matching `fs.watch()`. Set `persistent: false` when the watcher should not keep the process alive.
- Directory watching inherits core `fs.watch()` caveats. Use `poll` for listed files on filesystems that drop native events. It also helps when a symlink in a parent directory changes without notifying the target directory.

### Stress testing

Run `pnpm build`, then `node --expose-gc tests/stress.mjs`. The default run registers 10,000 paths across 500 directories, launches 1,000 children, and checks 50 batches of 20 atomic replacements. It reports latency, memory, and live watcher counts.

## FAQ

### Why not chokidar or @parcel/watcher?

Use them when you want to watch a directory, glob, or project tree. They are general-purpose file watchers, and they are usually the better choice for build tools, static site generators, and app dev servers.

`node-watcher-hook` is for the opposite shape: a runtime already observed the exact files loaded by user code, and a parent process needs to watch that explicit list. In that model, parent-directory `fs.watch` handles avoid per-file watcher churn and keep policy in the consumer.

An editor can save a file by renaming a temporary file over it. On systems where `fs.watch()` follows the original inode, a per-file watch can miss later edits. Watching the parent directory lets the watcher follow the name across replacements. Files in the same directory share a handle.

### Should I use this for plain file watching?

Probably not. If you want glob expansion, recursive directory discovery, or a watch CLI, use a package that is designed for that. This package deliberately has no glob engine, no recursive directory mode, no restart policy, and no public CLI.

Use this when your tool implements a Node-based runtime and needs reusable pieces for dependency reporting, child-to-parent transport, and explicit file-list watching.

### Why use an inherited fd instead of process.send or a named pipe?

`process.send` can interfere with user IPC in child processes, and Node loader hooks may run off the main thread. Named pipes avoid those issues, but they introduce filesystem paths, PID-derived identity, container path problems, and connection races.

An inherited fd is private to the child process, available from worker threads, has no filesystem path, and is ready before user code starts. The parent creates the pipe, passes the fd to the child, and reads framed dependency events from that fd. `connectIpc()` also checks the parent process id before writing so the environment cannot leak into grandchildren and corrupt an unrelated fd.
