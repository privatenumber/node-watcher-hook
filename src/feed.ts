import * as Module from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { DependencyEvent } from './types.js';

type ResolveContext = {
	parentURL?: string;
};

type ResolveResult = {
	url: string;
	format?: string | null;
};

type NextResolve = (
	specifier: string,
	context: ResolveContext,
) => ResolveResult;

type RegisterHooks = (hooks: {
	resolve: (
		specifier: string,
		context: ResolveContext,
		nextResolve: NextResolve,
	) => ResolveResult;
}) => {
	deregister?: () => void;
};

export type ObserveDependenciesOptions = {
	signal?: AbortSignal;
};

const { registerHooks } = (Module as typeof Module & { registerHooks?: RegisterHooks });

const toFilePath = (
	url: string | undefined,
) => {
	if (!url?.startsWith('file:')) {
		return;
	}

	try {
		return fileURLToPath(url);
	} catch {}
};

const isModuleNotFound = (
	error: unknown,
) => (
	typeof error === 'object'
	&& error
	&& 'code' in error
	&& (
		error.code === 'ERR_MODULE_NOT_FOUND'
		|| error.code === 'MODULE_NOT_FOUND'
	)
);

const isPathSpecifier = (
	specifier: string,
) => (
	path.isAbsolute(specifier)
	|| specifier === '.'
	|| specifier === '..'
	|| specifier.startsWith('./')
	|| specifier.startsWith('../')
);

const getMissingPath = (
	error: unknown,
	specifier: string,
	parentUrl: string | undefined,
) => {
	if (
		typeof error === 'object'
		&& error
		&& 'url' in error
		&& typeof error.url === 'string'
	) {
		return toFilePath(error.url);
	}

	const parentPath = toFilePath(parentUrl);
	if (parentPath && isPathSpecifier(specifier)) {
		return path.resolve(path.dirname(parentPath), specifier);
	}
};

const getParentPath = (
	parentUrl: string | undefined,
) => toFilePath(parentUrl);

export const observeDependencies = (
	onDependency: (event: DependencyEvent) => void,
	options: ObserveDependenciesOptions = {},
) => {
	if (!registerHooks) {
		throw new Error('node-watcher-hook requires node:module.registerHooks for observeDependencies()');
	}

	const { signal } = options;
	if (signal?.aborted) {
		return () => {};
	}

	const hook = registerHooks({
		resolve(specifier, context, nextResolve) {
			try {
				const resolved = nextResolve(specifier, context);
				const filePath = toFilePath(resolved.url);
				if (filePath) {
					onDependency({
						path: filePath,
						parentPath: getParentPath(context.parentURL),
					});
				}

				return resolved;
			} catch (error) {
				if (isModuleNotFound(error)) {
					const missingPath = getMissingPath(error, specifier, context.parentURL);
					if (missingPath) {
						onDependency({
							path: missingPath,
							parentPath: getParentPath(context.parentURL),
							missing: true,
						});
					}
				}

				throw error;
			}
		},
	});

	let stopped = false;
	const stop = () => {
		if (stopped) {
			return;
		}

		stopped = true;
		signal?.removeEventListener('abort', stop);
		hook.deregister?.();
	};
	signal?.addEventListener('abort', stop, { once: true });

	return stop;
};
