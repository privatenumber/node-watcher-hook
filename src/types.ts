export type DependencyEvent = {
	path: string;
	parentPath?: string;
	missing?: true;
};
