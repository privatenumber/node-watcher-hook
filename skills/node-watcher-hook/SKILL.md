---
name: node-watcher-hook
description: Use node-watcher-hook to report Node module dependencies and watch explicit file lists. Use when importing from `node-watcher-hook`, `node-watcher-hook/watcher`, `node-watcher-hook/ipc`, or `node-watcher-hook/register`.
---

# node-watcher-hook

Low-level utilities for Node tools that need dependency-aware watch behavior.

## Exports

| Export | Description |
| --- | --- |
| `node-watcher-hook/watcher` | `createFileWatcher()` for watching an explicit file list using parent-directory `fs.watch` handles and realpath filtering. Returns a single-consumer `AsyncIterable<WatchEvent[]>`. |
| `node-watcher-hook/ipc` | `createIpc()`, `connectIpc()`, `readFrames()`, `readDependencies()`, `isDependencyMessage()`, and `IpcMessage` for fd-based child-to-parent event transport. |
| `node-watcher-hook/register` | Side-effect `--import` entry that registers a dependency-reporting hook. |
| `node-watcher-hook` | Main export for `observeDependencies()` plus re-exports. |

All subpaths support ESM `import` and CommonJS `require()`.

## Patterns

- Keep globs, include/exclude policy, restart behavior, and signal handling in the consumer.
- Use `createFileWatcher()` only with absolute or consumer-normalized paths.
- Consume watcher changes with `for await (const events of watcher)`. Each iteration yields a debounced batch.
- Use `watchDirectory()` for direct child discovery. Filter `listed: false` events by `type` if you only need creates. Call `unwatchDirectory()` when a discovery directory is no longer needed.
- Use `createIpc()` when spawning a child with `process.execPath`. Pass its `stdio` and merge `ipc.env` into the child environment. Consume `ipc.read(child)` immediately. Use one writer per child because concurrent writes can corrupt the stream.
- Use `connectIpc()` inside existing loader hooks. It returns `undefined` when no safe parent channel is configured.
- `register` observes the main thread and forwards worker-thread observations through a `BroadcastChannel` to the single main-thread writer. When calling `connectIpc()` directly, forward worker events through a `MessagePort` or `BroadcastChannel` to one writer. Keep JSON payloads within 16 MiB.
- `ipc.read(child)` yields `IpcMessage` objects with a string `type`; use `readFrames()` only when raw frames are needed. Both reject malformed or truncated frames. Retain the graph on failure.
- Add dependencies as they arrive. Retire stale paths only after a successful fresh run and complete stream consumption. Keep previous and newly observed paths on failure. Cached imports can skip load hooks.
- Watch explicit filesystem reads separately. Expand missing candidates according to the runtime's extension, index, and alias rules.
- Dependency messages are flat: `{ type: 'dependency', path, parentPath?, missing?: true }`.
- `readDependencies()` normalizes `path` and `parentPath`: absolute paths pass through, valid `file:` URLs become file paths, and non-file values are dropped.
- Set `NODE_WATCHER_HOOK_DEBUG=1` to debug refused child channels, failed sends, and raw frames dropped by `ipc.read(child)`.

## Node version floor

- `watcher` and `ipc` support Node 18 and later.
- `observeDependencies()` and `register` require `node:module.registerHooks` (Node 22.15+ on the 22.x line, or Node 23.5+).
