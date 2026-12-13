import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { ChildProcess, StdioOptions } from 'node:child_process';
import type { Socket } from 'node:net';
import type { DependencyEvent } from './types.js';

const envFileDescriptor = 'NODE_WATCHER_HOOK_FD';
const envParentProcessId = 'NODE_WATCHER_HOOK_PID';
const envDebug = 'NODE_WATCHER_HOOK_DEBUG';

const headerLength = 4;
const maxFrameLength = 16 * 1024 * 1024;

export type IpcMessage = {
	type: string;
} & Record<string, unknown>;

export type DependencyMessage = DependencyEvent & {
	type: 'dependency';
};

export type FrameStream = AsyncIterable<Buffer | Uint8Array | string> & {
	destroy?: (error?: Error) => void;
};

export type ReadOptions = {
	signal?: AbortSignal;
};

export type ParentIpc = {
	fd: number;
	stdio: StdioOptions;
	env: Record<string, string>;
	read(child: ChildProcess, options?: ReadOptions): AsyncGenerator<IpcMessage>;
};

export type ParentIpcOptions = {
	stdio?: StdioOptions;
};

export type ChildIpc = {
	send(message: unknown): void;
};

const toError = (
	error: unknown,
) => (
	error instanceof Error
		? error
		: new Error(String(error))
);

const debug = (
	message: string,
) => {
	if (process.env[envDebug] !== '1') {
		return;
	}

	try {
		fs.writeSync(2, `[node-watcher-hook] ${message}\n`);
	} catch {}
};

const normalizeStdio = (
	stdio: StdioOptions | undefined,
) => {
	if (!stdio) {
		return [
			'inherit',
			'inherit',
			'inherit',
		] satisfies StdioOptions[];
	}

	if (typeof stdio === 'string') {
		return [
			stdio,
			stdio,
			stdio,
		] satisfies StdioOptions[];
	}

	const streams = [...stdio];
	// spawn defaults omitted stdin, stdout and stderr entries to pipes.
	while (streams.length < 3) {
		streams.push('pipe');
	}
	return streams;
};

const stringify = (
	message: unknown,
) => {
	try {
		const json = JSON.stringify(message) as string | undefined;
		if (json === undefined) {
			debug('connectIpc().send() dropped a message JSON cannot represent');
		}
		return json;
	} catch (error) {
		debug(`connectIpc().send() dropped a message: ${toError(error).message}`);
	}
};

const encodeMessage = (
	message: unknown,
) => {
	const json = stringify(message);
	if (json === undefined) {
		return;
	}

	const length = Buffer.byteLength(json);
	if (length > maxFrameLength) {
		debug(`connectIpc().send() dropped a ${length}-byte message over the ${maxFrameLength}-byte limit`);
		return;
	}

	const frame = Buffer.allocUnsafe(headerLength + length);
	frame.writeUInt32BE(length, 0);
	frame.write(json, headerLength, 'utf8');
	return frame;
};

const getErrorCode = (
	error: unknown,
) => (error as NodeJS.ErrnoException | undefined)?.code;

const isRetryable = (
	error: unknown,
) => {
	const code = getErrorCode(error);
	return code === 'EAGAIN' || code === 'EINTR';
};

const sleepSignal = new Int32Array(new SharedArrayBuffer(4));

const maxStalledAttempts = 6;

const writeFully = (
	fileDescriptor: number,
	frame: Buffer,
) => {
	let offset = 0;
	let stalledAttempts = 0;
	while (offset < frame.length) {
		let written = 0;
		try {
			written = fs.writeSync(fileDescriptor, frame, offset, frame.length - offset);
		} catch (error) {
			if (isRetryable(error)) {
				Atomics.wait(sleepSignal, 0, 0, 1);
				continue;
			}
			throw error;
		}

		if (written > 0) {
			offset += written;
			stalledAttempts = 0;
			continue;
		}

		if (stalledAttempts >= maxStalledAttempts) {
			throw new Error(`write made no progress after ${offset} of ${frame.length} bytes`);
		}
		stalledAttempts += 1;
		Atomics.wait(sleepSignal, 0, 0, 2 ** stalledAttempts);
	}
};

const frameError = (
	message: string,
	cause?: unknown,
) => Object.assign(
	new Error(`node-watcher-hook IPC: ${message}`, { cause }),
	{ code: 'ERR_NODE_WATCHER_HOOK_IPC_FRAME' },
);

const parseFrame = (
	frame: Buffer,
): unknown => {
	try {
		return JSON.parse(frame.toString('utf8'));
	} catch (error) {
		throw frameError('frame is not valid JSON', error);
	}
};

const parseFileDescriptor = (
	rawFileDescriptor: string | undefined,
) => {
	if (!rawFileDescriptor) {
		return;
	}

	const fileDescriptor = Number(rawFileDescriptor);
	if (!Number.isInteger(fileDescriptor) || fileDescriptor < 0) {
		return;
	}

	return fileDescriptor;
};

const isExpectedParent = () => (
	process.env[envParentProcessId] === String(process.ppid)
);

const isIpcMessage = (
	message: unknown,
): message is IpcMessage => (
	typeof message === 'object'
	&& message !== null
	&& 'type' in message
	&& typeof message.type === 'string'
);

export const isDependencyMessage = (
	message: unknown,
): message is DependencyMessage => (
	typeof message === 'object'
	&& message !== null
	&& 'type' in message
	&& message.type === 'dependency'
	&& 'path' in message
	&& typeof message.path === 'string'
	&& (!('parentPath' in message) || typeof message.parentPath === 'string')
	&& (!('missing' in message) || message.missing === true)
);

const normalizeDependencyPath = (
	dependencyPath: string,
) => {
	if (dependencyPath.startsWith('file:')) {
		try {
			return fileURLToPath(dependencyPath);
		} catch {
			return;
		}
	}

	if (path.isAbsolute(dependencyPath)) {
		return dependencyPath;
	}
};

export const createIpc = (
	options: ParentIpcOptions = {},
): ParentIpc => {
	const stdio = normalizeStdio(options.stdio);
	const fd = stdio.length;
	stdio.push('pipe');

	return {
		fd,
		stdio,
		env: {
			[envFileDescriptor]: String(fd),
			[envParentProcessId]: String(process.pid),
		},
		read: (child, readOptions) => {
			const stream = child.stdio[fd];
			if (!stream) {
				throw new Error(`Child process stdio[${fd}] is not readable`);
			}

			const socket = stream as Socket;
			if (readingStreams.has(socket)) {
				throw new Error(`Child process stdio[${fd}] is already being read`);
			}
			readingStreams.add(socket);
			const messages = readMessages(readFrames(socket, readOptions));
			// A generator's return() before its first next() skips its finally block,
			// so close the channel here or children would block on a reader that left
			const { return: returnMessages } = messages;
			messages.return = (value) => {
				socket.destroy();
				return returnMessages.call(messages, value);
			};
			return messages;
		},
	};
};

export const connectIpc = (): ChildIpc | undefined => {
	if (!isExpectedParent()) {
		debug(
			`connectIpc() refused: ${envParentProcessId}=${JSON.stringify(
				process.env[envParentProcessId],
			)} does not match process.ppid=${process.ppid}`,
		);
		return;
	}

	const rawFileDescriptor = process.env[envFileDescriptor];
	const fileDescriptor = parseFileDescriptor(rawFileDescriptor);
	if (fileDescriptor === undefined) {
		debug(
			`connectIpc() refused: ${envFileDescriptor}=${JSON.stringify(rawFileDescriptor)}`,
		);
		return;
	}

	let closed = false;
	return {
		send(message) {
			if (closed) {
				return;
			}

			const frame = encodeMessage(message);
			if (!frame) {
				return;
			}

			try {
				writeFully(fileDescriptor, frame);
			} catch (error) {
				// Another frame cannot safely follow a partially written payload.
				closed = true;
				debug(`connectIpc().send() failed: ${toError(error).message}`);
			}
		},
	};
};

const readMessages = async function* readMessages(
	messages: AsyncIterable<unknown>,
): AsyncGenerator<IpcMessage> {
	for await (const message of messages) {
		if (isIpcMessage(message)) {
			yield message;
		} else {
			debug('ParentIpc.read() dropped a frame without a string type');
		}
	}
};

const readingStreams = new WeakSet<Socket>();

export const readFrames = async function* readFrames(
	stream: FrameStream,
	options: ReadOptions = {},
): AsyncGenerator<unknown> {
	const { signal } = options;
	const header = Buffer.allocUnsafe(headerLength);
	let target = header;
	let offset = 0;

	const abort = () => {
		stream.destroy?.();
	};

	if (signal?.aborted) {
		abort();
		throw signal.reason;
	}
	signal?.addEventListener('abort', abort, { once: true });

	try {
		for await (const chunk of stream) {
			signal?.throwIfAborted();
			const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
			let cursor = 0;
			while (cursor < bytes.length) {
				const size = Math.min(target.length - offset, bytes.length - cursor);
				target.set(bytes.subarray(cursor, cursor + size), offset);
				cursor += size;
				offset += size;
				if (offset < target.length) {
					continue;
				}
				offset = 0;
				if (target === header) {
					const length = header.readUInt32BE();
					if (!length) {
						throw frameError('received an empty frame');
					}
					if (length > maxFrameLength) {
						throw frameError(`frame length ${length} exceeds the ${maxFrameLength}-byte limit`);
					}
					target = Buffer.allocUnsafe(length);
				} else {
					yield parseFrame(target);
					signal?.throwIfAborted();
					target = header;
				}
			}
		}
		signal?.throwIfAborted();
		if (target !== header || offset) {
			throw frameError(`truncated frame (${offset} of ${target.length} bytes)`);
		}
	} catch (error) {
		signal?.throwIfAborted();
		throw error;
	} finally {
		signal?.removeEventListener('abort', abort);
	}
};

export const readDependencies = async function* readDependencies(
	messages: AsyncIterable<unknown>,
): AsyncGenerator<DependencyEvent> {
	for await (const message of messages) {
		if (isDependencyMessage(message)) {
			const dependencyPath = normalizeDependencyPath(message.path);
			if (!dependencyPath) {
				continue;
			}

			const event: DependencyEvent = { path: dependencyPath };
			if (message.parentPath) {
				const parentPath = normalizeDependencyPath(message.parentPath);
				if (parentPath) {
					event.parentPath = parentPath;
				}
			}
			if (message.missing) {
				event.missing = true;
			}

			yield event;
		}
	}
};
