# Examples

Run `pnpm build` first. These examples self-import `node-watcher-hook` by package name, so they resolve through the package `exports` map to `dist/`.

| Example | Shows | Runtime |
| --- | --- | --- |
| `watch-files.mjs` | Explicit file-list watching with debounced event batches. | Watcher layer only. |
| `report-dependencies.mjs` | Dependency events from a child process over the inherited fd transport. | Requires `node:module.registerHooks` via `node-watcher-hook/register`. |
| `watch-restart.mjs` | Minimal watch-mode supervisor built from dependency reporting plus file watching. | Requires `node:module.registerHooks` via `node-watcher-hook/register`. |

## Watch files

```sh
node examples/watch-files.mjs --debounce=50 src/index.ts
node examples/watch-files.mjs --poll=500 --directory=src src/index.ts
```

## Report dependencies

```sh
node examples/report-dependencies.mjs ./app.mjs -- --app-flag
```

## Watch and restart

```sh
node examples/watch-restart.mjs --debounce=100 ./app.mjs -- --app-flag
node examples/watch-restart.mjs --poll=500 --kill-signal=SIGINT ./app.mjs
```

There is no standalone example for the lower-level `connectIpc()`-inside-an-existing-loader shape. That integration needs a real loader or transform hook; consumers such as tsx own that layer and can call `connectIpc()` from their existing hooks.
