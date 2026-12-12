Module {
	name: 'flow'
	description: 'Explicit-lifetime V streaming and telemetry library: bounded backpressure channels and batches, zero-boxing pull/push pipelines with storage.journal checkpointing, tumbling/sliding/session windows with monotonic watermarks and late-data policies, and unit-checked industrial telemetry with offline spooling'
	version: '0.1.1'
	license: 'MIT'
	author: 'Lukasz Radkiewicz'
	repo_url: 'https://github.com/radoxv/flow'
	repo_branch: 'main'
	dependencies: [
		'https://github.com/radoxv/base',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/kernels',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/tasks',
		'https://github.com/radoxv/storage',
	]
}
