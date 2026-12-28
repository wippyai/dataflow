# Changelog

## Unreleased

* Preserve an agent node's successful fallback route across iterations and recovery, clearing it when the configured agent or model changes. Requires Agent 0.5.5 or later.
* Wake an existing orchestrator when it claims a signal generation. A clean exit that released an older generation no longer fails newly activated work; actual owner crashes still fail without restarting the workflow.

## [0.7.56](https://github.com/wippyai/dataflow/compare/v0.7.55...v0.7.56) (2026-12-28)


### Bug Fixes

* **persist:** strip applied commit payloads and reclaim SQLite pages after retention sweeps ([#204](https://github.com/wippyai/dataflow/issues/204)) ([c6e9281](https://github.com/wippyai/dataflow/commit/c6e9281f9f46bf5860ce63ebeb30e010a4b5ed61))

## [0.7.55](https://github.com/wippyai/dataflow/compare/v0.7.54...v0.7.55) (2026-12-27)


### Bug Fixes

* **overseer:** retry transient raft errors during singleton claim and reclaim peer boot-epoch orphans ([#200](https://github.com/wippyai/dataflow/issues/200)) ([0b4caa5](https://github.com/wippyai/dataflow/commit/0b4caa555546fbc32cbbd5c1c9666c76beee1974))
* **retention:** include iteration.result and iteration.error in diagnostic pruning ([#201](https://github.com/wippyai/dataflow/issues/201)) ([ec63616](https://github.com/wippyai/dataflow/commit/ec636166cc82fd0a1a2e363599f73d008ff8bd7b))
* **runner:** declare the runner group both dataflow services open ([#202](https://github.com/wippyai/dataflow/issues/202)) ([111cf55](https://github.com/wippyai/dataflow/commit/111cf5595a56bd77405f92ac5196f2380bb7e3c6))

## [0.7.54](https://github.com/wippyai/dataflow/compare/v0.7.53...v0.7.54) (2026-12-24)


### Features

* **runner:** distribute workflow execution across pg.scope node runners ([#198](https://github.com/wippyai/dataflow/issues/198)) ([33a7b6c](https://github.com/wippyai/dataflow/commit/33a7b6c8f0e7282b52dff5ffd7c07ac73c550bca))

## [0.7.53](https://github.com/wippyai/dataflow/compare/v0.7.52...v0.7.53) (2026-12-24)


### Bug Fixes

* **dataflow:** add bounded standby backoff on repeated MONITOR_DOWN ([#196](https://github.com/wippyai/dataflow/issues/196)) ([88bc886](https://github.com/wippyai/dataflow/commit/88bc8868ec3392537974988a8f96dd49a25fa24a))

## [0.7.52](https://github.com/wippyai/dataflow/compare/v0.7.51...v0.7.52) (2026-12-23)


### Bug Fixes

* **dataflow:** cluster-safe CONSISTENT overseer singleton and EVENTUAL workflow orchestrators ([#194](https://github.com/wippyai/dataflow/issues/194)) ([b8feba4](https://github.com/wippyai/dataflow/commit/b8feba4d356cb1fda01cf46388fa850788e041d1))

## [0.7.51](https://github.com/wippyai/dataflow/compare/v0.7.50...v0.7.51) (2026-12-22)


### Features

* a run an agent started refuses functions that ask for approval ([#175](https://github.com/wippyai/dataflow/issues/175)) ([5256ba5](https://github.com/wippyai/dataflow/commit/5256ba52b018cdddea5cda4465eab5b65890d772))

## [0.7.50](https://github.com/wippyai/dataflow/compare/v0.7.49...v0.7.50) (2026-12-22)


### Features

* **agent:** wait durably while the model provider refuses a step ([175ff83](https://github.com/wippyai/dataflow/commit/175ff835fbef83de6c7a52d5cf4356d02421a50f)). Each retry of an agent step runs its 'before step' hooks again, so a hook that writes must tolerate a repeat


### Bug Fixes

* **agent:** record the failed step when a wait outlasts the retry window ([126d8b8](https://github.com/wippyai/dataflow/commit/126d8b86b50bf15c58fc8b8b8943c42fe3e333ad))
* **agent:** record the failed step when a wait outlasts the retry window ([e634683](https://github.com/wippyai/dataflow/commit/e6346830e8a51759baf7dfb5e070d86942935827))
* **api:** dataflow endpoints no longer return actor_context ([558e4f2](https://github.com/wippyai/dataflow/commit/558e4f2c149e6e3e399d1faf058932229bedcb68))
* **api:** dataflow endpoints no longer return actor_context ([f3332e8](https://github.com/wippyai/dataflow/commit/f3332e89367ea0d10c41e8519552aeb65c7476a2))
* **api:** the endpoints follow the router the app names ([3450d0f](https://github.com/wippyai/dataflow/commit/3450d0f40fb45584552dd36ce44600e67f55109f))
* **api:** the endpoints follow the router the app names ([ee2f105](https://github.com/wippyai/dataflow/commit/ee2f1054d94842ffc657a6c5c4eacc33ce976a9e))
* **client:** keep the kind of an error when context is added to its text ([8765e60](https://github.com/wippyai/dataflow/commit/8765e609046ea07ff26205065dbd6ad49918b0f8))
* **client:** keep the kind of an error when context is added to its text ([4f8e941](https://github.com/wippyai/dataflow/commit/4f8e941da30675dc7b0978748255156d90274bc2))

## [0.7.49](https://github.com/wippyai/dataflow/compare/v0.7.48...v0.7.49) (2026-12-21)


### Features

* **client:** activate and wait for a workflow in two steps ([9bc519f](https://github.com/wippyai/dataflow/commit/9bc519f4666b3fb10cce414cbbe5dc70b039654a))
* **client:** activate and wait for a workflow in two steps ([fcc0f3a](https://github.com/wippyai/dataflow/commit/fcc0f3a920dc3ff8869044ceec2e4b05b43b30da))


### Bug Fixes

* **retention:** a pass that removes nothing is logged at debug ([ac2b24f](https://github.com/wippyai/dataflow/commit/ac2b24f8f70dcdf5ecb0badb93c7c0d91f8db0bf))
* **retention:** a pass that removes nothing is logged at debug ([e1207c9](https://github.com/wippyai/dataflow/commit/e1207c9017668cd89bf96edc46ba2409c7bd9c4c))
* **session:** the state view reads its run again when the connection is back ([b7ffd32](https://github.com/wippyai/dataflow/commit/b7ffd325361d840e85ee30bc5ced19b4a61f57b7))

## [0.7.48](https://github.com/wippyai/dataflow/compare/v0.7.47...v0.7.48) (2026-12-21)


### Features

* **session:** an application names the library that builds a session run's chat artifact ([#171](https://github.com/wippyai/dataflow/issues/171)) ([960b9e0](https://github.com/wippyai/dataflow/commit/960b9e0bca555959f46cbe3159d599f13040d70e))


### Bug Fixes

* **agent:** a failed agent load keeps its typed cause ([#173](https://github.com/wippyai/dataflow/issues/173)) ([a81f41e](https://github.com/wippyai/dataflow/commit/a81f41eb5508674a646e9dee8c471403ffd94f41))
* **session:** a run's page shows no error in a chat that isolates its content ([#178](https://github.com/wippyai/dataflow/issues/178)) ([4205f16](https://github.com/wippyai/dataflow/commit/4205f1622efa75c118b2d933b926653dec9b5127))
* **session:** state view rows stay on one line, count in words and name their numbers ([#169](https://github.com/wippyai/dataflow/issues/169)) ([ed0dced](https://github.com/wippyai/dataflow/commit/ed0dced38f61647e9a45b11a778d9f93985542e8))

## [0.7.47](https://github.com/wippyai/dataflow/compare/v0.7.46...v0.7.47) (2026-12-21)


### Bug Fixes

* **session:** starting a run needs no right to read module settings ([#170](https://github.com/wippyai/dataflow/issues/170)) ([1b4b357](https://github.com/wippyai/dataflow/commit/1b4b357b5678f3a0083d2da6d1a66e00553ad15f))

## [0.7.46](https://github.com/wippyai/dataflow/compare/v0.7.45...v0.7.46) (2026-12-21)


### Features

* **session:** session_artifact_func_id requirement names the chat artifact function for session runs ([#166](https://github.com/wippyai/dataflow/issues/166)) ([f6151c6](https://github.com/wippyai/dataflow/commit/f6151c64d660e549fcad43692f7475954d6c06db))


### Bug Fixes

* **session:** return a delegated agent's artifacts with the delegation result ([#168](https://github.com/wippyai/dataflow/issues/168)) ([141bac8](https://github.com/wippyai/dataflow/commit/141bac8a1d36307b407dcfecf17b913b6ba65e5f))

## [0.7.45](https://github.com/wippyai/dataflow/compare/v0.7.44...v0.7.45) (2026-12-20)


### Bug Fixes

* **session:** ship a built stylesheet for the dataflow views instead of the Tailwind CDN script ([#164](https://github.com/wippyai/dataflow/issues/164)) ([7549fb5](https://github.com/wippyai/dataflow/commit/7549fb592f9d9a045752412cdf777827761c9ad7))

## [0.7.44](https://github.com/wippyai/dataflow/compare/v0.7.43...v0.7.44) (2026-12-16)


### Bug Fixes

* **overseer:** run the safety scan at its interval under traffic ([#162](https://github.com/wippyai/dataflow/issues/162)) ([3620ea3](https://github.com/wippyai/dataflow/commit/3620ea3f6aedbda8e092a6ee0f04e45967ee6f69))

## [0.7.43](https://github.com/wippyai/dataflow/compare/v0.7.42...v0.7.43) (2026-12-16)


### Bug Fixes

* **overseer:** keep driving a decision chain while the durable generation advances ([#160](https://github.com/wippyai/dataflow/issues/160)) ([d800ecb](https://github.com/wippyai/dataflow/commit/d800ecb25768857a3a54ecfed3dfdd4f8a452d58))

## [0.7.42](https://github.com/wippyai/dataflow/compare/v0.7.41...v0.7.42) (2026-12-16)


### Bug Fixes

* **func:** reject invalid persisted retry state ([#155](https://github.com/wippyai/dataflow/issues/155)) ([2c79d97](https://github.com/wippyai/dataflow/commit/2c79d9724134241c3ccf177a575cf0195b866142))
* **persist:** store non-JSON text declared as JSON with the text content type ([#159](https://github.com/wippyai/dataflow/issues/159)) ([e69f3a7](https://github.com/wippyai/dataflow/commit/e69f3a7c58fbe032e7ffe0152ba2eddbc6d7814d))

## [0.7.41](https://github.com/wippyai/dataflow/compare/v0.7.40...v0.7.41) (2026-12-07)


### Bug Fixes

* **retention:** delete finished unowned flow families after a window ([#152](https://github.com/wippyai/dataflow/issues/152)) ([7038995](https://github.com/wippyai/dataflow/commit/703899500b1daa44457447cf2b664a0bc04c9eee))

## [0.7.40](https://github.com/wippyai/dataflow/compare/v0.7.39...v0.7.40) (2026-12-07)


### Bug Fixes

* **dataflow:** delete finished workflow families through the client ([#150](https://github.com/wippyai/dataflow/issues/150)) ([336f60b](https://github.com/wippyai/dataflow/commit/336f60b7bab0ca6dd273486b1246a97378459fd9))

## [0.7.39](https://github.com/wippyai/dataflow/compare/v0.7.38...v0.7.39) (2026-11-26)


### Features

* **agent:** persist history authors and preserve reference routing ([#131](https://github.com/wippyai/dataflow/issues/131)) ([5697c4a](https://github.com/wippyai/dataflow/commit/5697c4a0858defc21b3852bb0a7c5e4da7df1b41))


### Bug Fixes

* **retention:** drain diagnostic backlog ([#147](https://github.com/wippyai/dataflow/issues/147)) ([b715c85](https://github.com/wippyai/dataflow/commit/b715c851ea0312ecdb7a0f9b1911ef73592b0e0f))

## [0.7.38](https://github.com/wippyai/dataflow/compare/v0.7.37...v0.7.38) (2026-11-22)


### Bug Fixes

* expose the parked arm reference in pending signal inspection ([#144](https://github.com/wippyai/dataflow/issues/144)) ([61b19ca](https://github.com/wippyai/dataflow/commit/61b19cad33742c513908f3dd89df4e11a3ce7e72))

## [0.7.37](https://github.com/wippyai/dataflow/compare/v0.7.36...v0.7.37) (2026-11-11)


### Bug Fixes

* **agent:** retain native request failure outcomes and step latency ([#142](https://github.com/wippyai/dataflow/issues/142)) ([3751d7f](https://github.com/wippyai/dataflow/commit/3751d7f2ffa667a98efa4e38ef289e257a2f9339))

## [0.7.36](https://github.com/wippyai/dataflow/compare/v0.7.35...v0.7.36) (2026-11-09)


### Bug Fixes

* count rejected finish turns toward the stall limit ([#140](https://github.com/wippyai/dataflow/issues/140)) ([c8587a4](https://github.com/wippyai/dataflow/commit/c8587a4a8055c3fcb3e82232df519bdb269d2205))
* log node and workflow failures ([#139](https://github.com/wippyai/dataflow/issues/139)) ([f1eb535](https://github.com/wippyai/dataflow/commit/f1eb53515eacfa9847203cefcf2fa9674b4bbe74))

## [0.7.35](https://github.com/wippyai/dataflow/compare/v0.7.34...v0.7.35) (2026-11-04)


### Features

* **agent:** adopt the stable request prefix ([#136](https://github.com/wippyai/dataflow/issues/136)) ([5963871](https://github.com/wippyai/dataflow/commit/5963871f24c551b6c087354e219bb13b56d98bb1))
* **agent:** run the tool calls of one model turn concurrently ([#135](https://github.com/wippyai/dataflow/issues/135)) ([1ec7a44](https://github.com/wippyai/dataflow/commit/1ec7a4478748f69556a35ddf79c6aa31c7611d59))


### Bug Fixes

* **agent:** trigger checkpoints on the full context size ([#134](https://github.com/wippyai/dataflow/issues/134)) ([86a9da5](https://github.com/wippyai/dataflow/commit/86a9da5e8c8d497d1cf507328d1fd6db9dff08ab))

## [0.7.34](https://github.com/wippyai/dataflow/compare/v0.7.33...v0.7.34) (2026-10-31)


### Bug Fixes

* normalize agent run context conversation history ([#129](https://github.com/wippyai/dataflow/issues/129)) ([42d71e3](https://github.com/wippyai/dataflow/commit/42d71e35b6f788757e62fc66d9f4ff3195af612c))

## [0.7.33](https://github.com/wippyai/dataflow/compare/v0.7.32...v0.7.33) (2026-10-29)


### Features

* **func:** add retry policy with durable backoff ([#127](https://github.com/wippyai/dataflow/issues/127)) ([400b865](https://github.com/wippyai/dataflow/commit/400b865e92c2f692f2fef604ce732b76d3eb559b))


### Bug Fixes

* **package:** exclude native fixtures from local module trees ([#128](https://github.com/wippyai/dataflow/issues/128)) ([3486c6e](https://github.com/wippyai/dataflow/commit/3486c6ef8d896cfa6a62e007167335bfe8119400))
* **runner:** recover nodes from applied durable outcomes ([#124](https://github.com/wippyai/dataflow/issues/124)) ([117f7a1](https://github.com/wippyai/dataflow/commit/117f7a1dafa2e29302a2742b6c671e0565e91ffa))

## [0.7.32](https://github.com/wippyai/dataflow/compare/v0.7.31...v0.7.32) (2026-10-28)


### Bug Fixes

* **agent:** honor completion checks during persisted turn recovery ([#123](https://github.com/wippyai/dataflow/issues/123)) ([67de68b](https://github.com/wippyai/dataflow/commit/67de68b470ae85a6ad6323aa4895ccf1a943dca6))
* **flow:** compile reusable templates ([#125](https://github.com/wippyai/dataflow/issues/125)) ([97a237f](https://github.com/wippyai/dataflow/commit/97a237fbce95a416a520ad3e0abcc76b3213d056))
* **func:** handle async start errors and call events ([#121](https://github.com/wippyai/dataflow/issues/121)) ([f5f2c6e](https://github.com/wippyai/dataflow/commit/f5f2c6ee77329b77f6107fb7b0bc3d7525f384e9))
* preserve node failure causes and report routing errors ([#122](https://github.com/wippyai/dataflow/issues/122)) ([740c5ad](https://github.com/wippyai/dataflow/commit/740c5ada03dfd40b6a87cbb52339850bd38b780e))

## [0.7.31](https://github.com/wippyai/dataflow/compare/v0.7.30...v0.7.31) (2026-10-28)


### Bug Fixes

* bound execution policy snapshots by encoded size ([#119](https://github.com/wippyai/dataflow/issues/119)) ([0dbac51](https://github.com/wippyai/dataflow/commit/0dbac51a8bbedef2669bf95cb2e79f66bb93655b))
* expose typed flow and parked-signal inspection ([#118](https://github.com/wippyai/dataflow/issues/118)) ([9fdb14a](https://github.com/wippyai/dataflow/commit/9fdb14ac2deedd4893324295b08b821a00d28079))

## [0.7.30](https://github.com/wippyai/dataflow/compare/v0.7.29...v0.7.30) (2026-10-24)


### Bug Fixes

* **agent:** fail malformed tool calls through error targets ([#115](https://github.com/wippyai/dataflow/issues/115)) ([3daf35d](https://github.com/wippyai/dataflow/commit/3daf35d484d2bc253d47e6b0dd36a14e58f4aba1))

## [0.7.29](https://github.com/wippyai/dataflow/compare/v0.7.28...v0.7.29) (2026-10-22)


### Bug Fixes

* **dataflow:** preserve native causes in workflow failures ([#113](https://github.com/wippyai/dataflow/issues/113)) ([6ad00cd](https://github.com/wippyai/dataflow/commit/6ad00cd21251c6ea1fdd19dfd4759249dd9f4366))

## [0.7.28](https://github.com/wippyai/dataflow/compare/v0.7.27...v0.7.28) (2026-10-22)


### Features

* **agent:** dispatch after_persist for committed actions and report recall failures ([#111](https://github.com/wippyai/dataflow/issues/111)) ([d0c597b](https://github.com/wippyai/dataflow/commit/d0c597b65c1d4a3a73e652690baecb04e05087c0))

## [0.7.27](https://github.com/wippyai/dataflow/compare/v0.7.26...v0.7.27) (2026-10-21)


### Features

* route iteration inputs to body templates ([#108](https://github.com/wippyai/dataflow/issues/108)) ([09ffd02](https://github.com/wippyai/dataflow/commit/09ffd029a21681998e50ba851f32bdacd741e788))


### Bug Fixes

* report tool argument parse errors as observations ([#109](https://github.com/wippyai/dataflow/issues/109)) ([1f959ef](https://github.com/wippyai/dataflow/commit/1f959ef31d5a77ed56b387540202bc4f283a2d2b))

## [0.7.26](https://github.com/wippyai/dataflow/compare/v0.7.25...v0.7.26) (2026-10-20)


### Features

* **dataflow:** apply agent behavior controls after tool settlement ([#91](https://github.com/wippyai/dataflow/issues/91)) ([3c11327](https://github.com/wippyai/dataflow/commit/3c11327ad34ee4d807f11602cc80f27124dac325))
* preserve fallback routes and signal owner handoffs ([aa05ddb](https://github.com/wippyai/dataflow/commit/aa05ddbb0e61ae1c887af69519795bb8d9f79ded))


### Bug Fixes

* preserve owner exits and fenced claims during reconciliation ([#106](https://github.com/wippyai/dataflow/issues/106)) ([607fe82](https://github.com/wippyai/dataflow/commit/607fe82d6559d599d6867dcf862d9d6cc879db9b))
* preserve signal activation across clean owner handoff ([7ee3d4f](https://github.com/wippyai/dataflow/commit/7ee3d4f62ef105394b6c6e9ff310419b17a7ca8b))
* reject recovered route pins from a different agent or model ([4643087](https://github.com/wippyai/dataflow/commit/46430875770beedca76aa007c31013aaa78e3b30))
* require Agent with route pin support ([725b68b](https://github.com/wippyai/dataflow/commit/725b68b4f2ba021874b80c314746153533dda526))
* retain parked owner monitoring until exit ([539a978](https://github.com/wippyai/dataflow/commit/539a978489c7bcd0b54232b16db728e98c576eeb))
* use the atomic monitor established at spawn ([903003c](https://github.com/wippyai/dataflow/commit/903003cfe2f9e27587f9542b09f5bf405a7f73a3))

## [0.7.25](https://github.com/wippyai/dataflow/compare/v0.7.24...v0.7.25) (2026-10-14)


### Bug Fixes

* Live permission refresh requires both the execution identity resolver binding and refresh_perms set to true; the default is false. Refresh occurs at workflow activation and resume boundaries, including Await and recovery. Captured credential restrictions are preserved and resolver failures refuse execution.
* opt in to live authority at workflow resume boundaries ([#103](https://github.com/wippyai/dataflow/issues/103)) ([70f5ef9](https://github.com/wippyai/dataflow/commit/70f5ef931c02c6742e0e2cafa8654ca090a7bcee))

## [0.7.24](https://github.com/wippyai/dataflow/compare/v0.7.23...v0.7.24) (2026-10-06)


### Bug Fixes

* record activation failures in public dataflow error metadata ([#100](https://github.com/wippyai/dataflow/issues/100)) ([349fd71](https://github.com/wippyai/dataflow/commit/349fd714a8d2ba7f36eea49bc8b53209be130a30))

## [0.7.23](https://github.com/wippyai/dataflow/compare/v0.7.22...v0.7.23) (2026-10-05)


### Bug Fixes

* acquire the signal generation after the previous owner exits ([#98](https://github.com/wippyai/dataflow/issues/98)) ([509f728](https://github.com/wippyai/dataflow/commit/509f72853bfb85c3a2569681457883af64d53c92))

## [0.7.22](https://github.com/wippyai/dataflow/compare/v0.7.21...v0.7.22) (2026-10-01)


### Bug Fixes

* **agent:** answer duplicate finish calls before retrying ([#97](https://github.com/wippyai/dataflow/issues/97)) ([e0ad163](https://github.com/wippyai/dataflow/commit/e0ad16375738053d1cd31555236b3ef22cbc101e))
* wake the existing workflow owner after signal activation ([#95](https://github.com/wippyai/dataflow/issues/95)) ([4534b0e](https://github.com/wippyai/dataflow/commit/4534b0e1ad0a08d3ce726b338775ce8d64c2dd13))

## [0.7.21](https://github.com/wippyai/dataflow/compare/v0.7.20...v0.7.21) (2026-10-01)


### Features

* **agent:** permit the auto tool-choice fallback in any mode ([#88](https://github.com/wippyai/dataflow/issues/88)) ([7ac4ef8](https://github.com/wippyai/dataflow/commit/7ac4ef85f07c089d2630fb1276c649ea80e0d376))

## [0.7.20](https://github.com/wippyai/dataflow/compare/v0.7.19...v0.7.20) (2026-09-26)


### Features

* **agent:** cache the agent's history with a rolling history_tail marker ([#90](https://github.com/wippyai/dataflow/issues/90)) ([85427b2](https://github.com/wippyai/dataflow/commit/85427b29b1edf5eb055a6e1007169e1ac3921436))

## [0.7.19](https://github.com/wippyai/dataflow/compare/v0.7.18...v0.7.19) (2026-09-23)


### Bug Fixes

* **agent:** resolve tool_calling from one default in the agent node ([#82](https://github.com/wippyai/dataflow/issues/82)) ([1e31422](https://github.com/wippyai/dataflow/commit/1e314229d75c2337df5fe098505ed2a359d39728))

## [0.7.18](https://github.com/wippyai/dataflow/compare/v0.7.17...v0.7.18) (2026-09-22)

### Bug Fixes

* **agent:** cap consecutive turns that call no tool and give no answer ([b044352](https://github.com/wippyai/dataflow/commit/b04435220249c5756552f977196e8a2cb670114a))
* **agent:** make the unproductive-step bound configurable, named and durable ([e0ce006](https://github.com/wippyai/dataflow/commit/e0ce0068de4287ac0abf812438cf8e8bd7d68935))
* **persist:** call the workflow update handler through its local name ([bd8541c](https://github.com/wippyai/dataflow/commit/bd8541cccdc816163d6ee212b3cc132a3d1a4987))

## [0.7.17](https://github.com/wippyai/dataflow/compare/v0.7.16...v0.7.17) (2026-09-08)

### Features

* add optional host-configured dataflow diagnostic retention ([9692909](https://github.com/wippyai/dataflow/commit/9692909aba666d53d7ad6d9445c44d27f8fbaef3))

## [0.7.16](https://github.com/wippyai/dataflow/compare/v0.7.15...v0.7.16) (2026-09-02)

### Bug Fixes

* **agent:** empty assistant turn never completes the node ([56405d3](https://github.com/wippyai/dataflow/commit/56405d355e968a9f1c9f88c4f615c04567c759bd))

## [0.7.15](https://github.com/wippyai/dataflow/compare/v0.7.14...v0.7.15) (2026-08-28)

### Bug Fixes

* **agent:** validate structured finish arguments ([eaefd93](https://github.com/wippyai/dataflow/commit/eaefd932c6bb68d24af423b458e9edc44043d15f))
* **api:** declare exact dataflow dependencies ([4121cbf](https://github.com/wippyai/dataflow/commit/4121cbf0185328a101d56116a9375db9bc6b5ef1))

## [0.7.6](https://github.com/wippyai/dataflow/compare/v0.7.5...v0.7.6) (2026-08-10)


### Features

* **agent:** max_iterations joins the reserved agent-node inputs ([35cf94d](https://github.com/wippyai/dataflow/commit/35cf94d150aaf4496698001c8410ddab327ca868))
* **agent:** max_iterations joins the reserved agent-node inputs ([aa27014](https://github.com/wippyai/dataflow/commit/aa2701481828e850fc1903da1d30eb562832da11))
* **migrations:** assert UTF8 database encoding at install ([cc2a51f](https://github.com/wippyai/dataflow/commit/cc2a51fb63f03ba2fd38010ac3c92293deabb6a6))
* **migrations:** the database encoding is a day-one contract ([91dca33](https://github.com/wippyai/dataflow/commit/91dca336fa7ab4f328ab9b9aacfafe24e1a87ff9))


### Bug Fixes

* **agent:** answer sibling tool calls when the exit validator rejects finish ([66ede44](https://github.com/wippyai/dataflow/commit/66ede449207d2dc237815ffa5e043e222d834eed))
* **agent:** keep aggregate failure evidence derived from unhandled outcomes ([a3aacd4](https://github.com/wippyai/dataflow/commit/a3aacd42cc9d7122c6d3cc7e5a6e29a5fe9acc2f))
* **agent:** treat a nil-content named input as absent ([ea9ed60](https://github.com/wippyai/dataflow/commit/ea9ed60f030af863f660d9b3c2b3ba41afeeb536))
* answer sibling tool calls when exit validator rejects finish ([5723b80](https://github.com/wippyai/dataflow/commit/5723b80a9b56123ef0de7db820802dc6ec4a57d7))
* nil-resolved transform fields deliver no input; agent reserved carriers read absence ([05fe4ec](https://github.com/wippyai/dataflow/commit/05fe4ec4bb1d64fb851ee0a02147dc82a74901b3))
* **node:** a transform field resolving to nil delivers no input ([acc696d](https://github.com/wippyai/dataflow/commit/acc696dcdeb11072ca9542610d45b13db5d220d2))
* **persist:** complete the storage boundary; respect binary content ([9f85f18](https://github.com/wippyai/dataflow/commit/9f85f187f80d6e66d8f77282901167bfbfb09ec4))
* **persist:** the storage boundary covers every write and respects binary ([d8ac99f](https://github.com/wippyai/dataflow/commit/d8ac99fd7b74281eb2ecc32353ce5a13bcb02bde))
* **persist:** the storage boundary guarantees valid UTF-8 ([3a371c0](https://github.com/wippyai/dataflow/commit/3a371c09506a5f09a75e97d50bba6c1e7dd09c9e))
* **persist:** the storage boundary guarantees valid UTF-8 ([1b6699b](https://github.com/wippyai/dataflow/commit/1b6699be138c6da69c848c8719de0a087cf411eb))
* **runner:** a terminal process result always persists as valid content ([bc50465](https://github.com/wippyai/dataflow/commit/bc504655045d1180f23f844a13da9d4b2288f5a8))
* **runner:** a terminal process result always persists as valid content ([1b2176d](https://github.com/wippyai/dataflow/commit/1b2176dd32b3093774779ef185ae3129a33ae67e))
* **runner:** completion persists as its own batch; consumed child errors are not failure evidence ([64d2026](https://github.com/wippyai/dataflow/commit/64d20266059fb3b51606bad483bfb61e92353f03))
* **runner:** persist completion as a generation-fenced batch head ([7a9b985](https://github.com/wippyai/dataflow/commit/7a9b9853d2da6d737496239b2969897349701283))

## [0.7.5](https://github.com/wippyai/dataflow/compare/v0.7.4...v0.7.5) (2026-08-06)


### Bug Fixes

* **dataflow:** satisfy strict overseer boundaries ([2e45cd7](https://github.com/wippyai/dataflow/commit/2e45cd70ac2534525a5a41991918aff1b6ee186c))
* **dataflow:** satisfy strict overseer boundaries ([d4aab76](https://github.com/wippyai/dataflow/commit/d4aab7654b89c80a53a834ad431710632747c59b))

## [0.7.4](https://github.com/wippyai/dataflow/compare/v0.7.3...v0.7.4) (2026-08-01)


### Bug Fixes

* fence rolling yield handoffs ([85d6cf7](https://github.com/wippyai/dataflow/commit/85d6cf75af44188258591918db090c4ae5c3f412))
* fence rolling yield handoffs ([1fa7c94](https://github.com/wippyai/dataflow/commit/1fa7c945c6a80b19da4bf13b796cd40255f84483))

## [0.7.3](https://github.com/wippyai/dataflow/compare/v0.7.2...v0.7.3) (2026-08-01)


### Bug Fixes

* recover explicit replay conflicts portably ([6163214](https://github.com/wippyai/dataflow/commit/6163214ed7711b380da4174ad376c32d367df0a2))
* recover explicit replay conflicts portably ([2d34bd0](https://github.com/wippyai/dataflow/commit/2d34bd0eb75c318795a6580ca2300eed1c03a881))

## [0.7.2](https://github.com/wippyai/dataflow/compare/v0.7.1...v0.7.2) (2026-08-01)


### Bug Fixes

* **persist:** deduplicate concurrent yield creation ([#55](https://github.com/wippyai/dataflow/issues/55)) ([9550f89](https://github.com/wippyai/dataflow/commit/9550f89d29e9a5096c757fb3f142076511862dde))

## [0.7.1](https://github.com/wippyai/dataflow/compare/v0.7.0...v0.7.1) (2026-08-01)


### Bug Fixes

* **persist:** make mutable slot creation race-safe ([#53](https://github.com/wippyai/dataflow/issues/53)) ([7df3afe](https://github.com/wippyai/dataflow/commit/7df3afe41ee6aa67107963f96dc724cf34a056cc))

## [0.7.0](https://github.com/wippyai/dataflow/compare/v0.6.1...v0.7.0) (2026-07-31)


### Features

* **parallel:** add durable rolling scheduling ([#50](https://github.com/wippyai/dataflow/issues/50)) ([0eb810a](https://github.com/wippyai/dataflow/commit/0eb810a5bbf24ceb3a9391ee3c8353c0d6262d01))

## [0.6.1](https://github.com/wippyai/dataflow/compare/v0.6.0...v0.6.1) (2026-07-31)


### Bug Fixes

* **flow:** preserve agent capability overlays ([c53f6b2](https://github.com/wippyai/dataflow/commit/c53f6b2274abc45b25fdb3bb5398b60a72791145))

## [0.6.0](https://github.com/wippyai/dataflow/compare/v0.5.5...v0.6.0) (2026-07-25)


### Features

* **dataflow:** add durable execution frames ([7fc7639](https://github.com/wippyai/dataflow/commit/7fc7639a88c6919da0ac4059e38900137a496084))
* **dataflow:** add pure overseer lifecycle state ([0c68d50](https://github.com/wippyai/dataflow/commit/0c68d507e88d6ca222c5e0ff3d3d86e86b73eac6))
* **dataflow:** make workflow ownership restart-safe ([630c4ae](https://github.com/wippyai/dataflow/commit/630c4ae22f68750d2ce32393a27547f5ce01be56))
* **dataflow:** make workflow ownership restart-safe ([102f1e9](https://github.com/wippyai/dataflow/commit/102f1e983dfbec9c068561d2c38cfecc90a11590))
* **dataflow:** route client activation through overseer ([51e28e8](https://github.com/wippyai/dataflow/commit/51e28e8e29776b92ff052644609a33be445359ac))
* **dataflow:** supervise durable activations ([c9186d9](https://github.com/wippyai/dataflow/commit/c9186d91f443c650c243029e67a6f2b0de7cbc77))
* **persist:** add generation-fenced activations ([3d1d965](https://github.com/wippyai/dataflow/commit/3d1d9655ae7f9ea3de5cb18ee14efbbdbbad2e6a))
* **persist:** fence workflow lifecycle projections ([04a7417](https://github.com/wippyai/dataflow/commit/04a7417dad5126847ef5fb72ad55943f12677599))


### Bug Fixes

* **client:** authorize durable activation ([700f8b8](https://github.com/wippyai/dataflow/commit/700f8b8bf8708cbcf3df93007e0b5886a03e42d7))
* **dataflow:** bound overseer service authority ([d6e70b8](https://github.com/wippyai/dataflow/commit/d6e70b82aa9a669ef41b5ce2dc0216f7375539b3))
* **dataflow:** converge stale wake state ([586241f](https://github.com/wippyai/dataflow/commit/586241f40d641785b4fe754ff6f5bd7f3b32d850))
* **dataflow:** fence orchestrator lifecycle ([9f82b0a](https://github.com/wippyai/dataflow/commit/9f82b0a717d88e5fac0716efd07d95420a24bf80))


### Behavior Changes

* Active workflow ownership is recovered only across a full application restart. Losing the canonical orchestrator inside a running application now durably fails the exact activation generation instead of resurrecting it.
* Dataflow owns the lifecycle service actor and security group. Applications no longer inject a sweeper security scope.

## [0.5.5](https://github.com/wippyai/dataflow/compare/v0.5.4...v0.5.5) (2026-07-19)


### Bug Fixes

* claim orchestrator before state load ([27ac93d](https://github.com/wippyai/dataflow/commit/27ac93d97dd85268117023b15a118ebe6763947e))
* centralize durable signal wake recovery ([3425ee9](https://github.com/wippyai/dataflow/commit/3425ee9d1ba10cb059df7bffc0d43f1792001458))
* make dataflow PostgreSQL-safe ([c2435d3](https://github.com/wippyai/dataflow/commit/c2435d3fe31bb36b65b4e4af1212c9185d90ca7a))
* make dataflow PostgreSQL-safe ([2cb54fe](https://github.com/wippyai/dataflow/commit/2cb54fee2788146866b608a7b1c0e70d10aa0513))
* prevent terminal yield recovery loops ([38d8c6d](https://github.com/wippyai/dataflow/commit/38d8c6d3641c03f01ebd55f6162f15a065050cf8))
* preserve exact wake delivery acknowledgement ([f5c5d07](https://github.com/wippyai/dataflow/commit/f5c5d07a242da2bfea47ebf919affad2f520153b))
* reconcile idempotent recovery results ([43b0eaa](https://github.com/wippyai/dataflow/commit/43b0eaad7d227d88a455acf286a6ae7da92d8278))
* replay consumed signals to replacement yields ([bbf15e0](https://github.com/wippyai/dataflow/commit/bbf15e05306c5292a1a3b9cdb2a12d40847ff239))
* retry durable wakes until consumption ([0652173](https://github.com/wippyai/dataflow/commit/06521737739698c81666f904300fdb383cefc10d))

## [0.5.4](https://github.com/wippyai/dataflow/compare/v0.5.3...v0.5.4) (2026-07-17)


### Bug Fixes

* build wake_repo queries so they run on postgres, and run the wake tests ([e07cce2](https://github.com/wippyai/dataflow/commit/e07cce2e16bb2c6f00c5510b8ab2d5227fe0fe6d))
* preserve exact dataflow execution identity ([d5e83ff](https://github.com/wippyai/dataflow/commit/d5e83ff3a980653853cdfd57b0696b179513233b))

## [0.5.3](https://github.com/wippyai/dataflow/compare/v0.5.2...v0.5.3) (2026-07-17)


### Bug Fixes

* **agent:** resume control child DAGs after recovery ([35b96d0](https://github.com/wippyai/dataflow/commit/35b96d0e918234baf7ad95631e00b49dedb8500e))
* **agent:** resume control child DAGs after recovery ([578e1ce](https://github.com/wippyai/dataflow/commit/578e1cec7bd480ae8ea6b100758b99b607d770ae))

## [0.5.2](https://github.com/wippyai/dataflow/compare/v0.5.1...v0.5.2) (2026-07-13)


### Bug Fixes

* **dataflow:** harden durable wake delivery and packaging ([093cdf9](https://github.com/wippyai/dataflow/commit/093cdf976f44a1960d97e1d1235180e33f0d496c))
* **dataflow:** harden release startup and metadata ([57f8c5e](https://github.com/wippyai/dataflow/commit/57f8c5e535b0519c3c27ff0166027fd9708fc41e))
* **dataflow:** make durable wake delivery exact ([4c1ec29](https://github.com/wippyai/dataflow/commit/4c1ec29b05a7ce0d45755a60a3b9c6c020772efe))

## [0.5.1](https://github.com/wippyai/dataflow/compare/v0.5.0...v0.5.1) (2026-07-13)


### Bug Fixes

* **dataflow:** make durable wake recovery event-driven ([#30](https://github.com/wippyai/dataflow/pull/30))

## [0.5.0](https://github.com/wippyai/dataflow/compare/v0.4.31...v0.5.0) (2026-07-13)

### Breaking Changes

* Removed the polling `client:wait` API. Synchronous callers use
  `client:execute`; asynchronous callers use `client:start` and retain the
  returned `dataflow_id`; in-flow composition uses the graph's native child
  commands. `interval_ms` status polling is no longer supported.


### Features

* add durable signal revival sweeper ([529a4d8](https://github.com/wippyai/dataflow/commit/529a4d884b75e5f2d3c7c57672948911dab33474))
* **dataflow:** make waits and recovery event driven ([6d6908c](https://github.com/wippyai/dataflow/commit/6d6908c39bdc8d5688e7b43fcf610840993428d8))
* **dataflow:** make waits and recovery event driven ([127b8c0](https://github.com/wippyai/dataflow/commit/127b8c013d24198a9006bb5e07667b95ef7676dd))
* **dataflow:** route agent checkpoints through canonical bindings ([2185a94](https://github.com/wippyai/dataflow/commit/2185a94eaccb211016b5d5c057df7943f0e9fd55))
* Define new param `web_host_origin_env` ([#1](https://github.com/wippyai/dataflow/issues/1)) ([0f663d9](https://github.com/wippyai/dataflow/commit/0f663d93030e2f890fe39d7ae26770192d48546f))
* Move code from userspace ([c5d4a45](https://github.com/wippyai/dataflow/commit/c5d4a452cdf23a8b1fe90ed2fe51ead60cf062ba))


### Bug Fixes

* bind dataflow sweeper security scope ([22e8bab](https://github.com/wippyai/dataflow/commit/22e8babec59a58ed0a682bf5c44484805e55d5ed))
* **ci:** repair release-please auth and version bumping ([#22](https://github.com/wippyai/dataflow/issues/22)) ([b0dc2be](https://github.com/wippyai/dataflow/commit/b0dc2bebff5e46c3f237d46985f9802f9d1e350d))
* dataflow_nodes table name ([#6](https://github.com/wippyai/dataflow/issues/6)) ([7a4b4a9](https://github.com/wippyai/dataflow/commit/7a4b4a9f4ee0cfa5904841e23b10d830c03c016f))
* declare modules/imports for require() under per-chunk import scoping ([8156953](https://github.com/wippyai/dataflow/commit/81569536e0c3f242a14b903348c11c4bc71c96d2))
* improve error handling, validation, and diagnostics in flow compiler ([#7](https://github.com/wippyai/dataflow/issues/7)) ([5b6d891](https://github.com/wippyai/dataflow/commit/5b6d891c8859fdc3c409b57ce40d2fdd05f8fe6b))
* preserve agent node context ([cf30632](https://github.com/wippyai/dataflow/commit/cf30632eb067350b1de86ca15bdf9861d210d026))
* recover pending commits on orchestrator restart ([ffdc855](https://github.com/wippyai/dataflow/commit/ffdc855fa3a43ea1f0aa1ef3c4259e14f7eb3462))
* relax dataflow revival sweep interval ([bda632e](https://github.com/wippyai/dataflow/commit/bda632e7486c408c0d507dc8fcc814070dc2855e))
* restore backward-compatible API across node, client, and func modules ([8939a59](https://github.com/wippyai/dataflow/commit/8939a599bc568bb5f059651f348ee336eedceed1))
* restore parallel node BC with on_error/filter/unwrap config API ([3e3e876](https://github.com/wippyai/dataflow/commit/3e3e87693b713506cd93b04978b47971332db1f5))
* stabilize dataflow revival sweeper ([ce39cdc](https://github.com/wippyai/dataflow/commit/ce39cdcade94945d3d44f582430e4a1634194471))

## [0.4.31](https://github.com/wippyai/dataflow/compare/v0.4.30...v0.4.31) (2026-07-12)


### Bug Fixes

* accept numeric millisecond timeouts in durable signal waits

## [0.4.1](https://github.com/wippyai/dataflow/compare/v0.4.0...v0.4.1) (2026-07-12)


### Bug Fixes

* stabilize dataflow revival sweeper ([ce39cdc](https://github.com/wippyai/dataflow/commit/ce39cdcade94945d3d44f582430e4a1634194471))

## [0.4.0](https://github.com/wippyai/dataflow/compare/v0.3.10...v0.4.0) (2026-07-09)


### Features

* add durable signal revival sweeper ([529a4d8](https://github.com/wippyai/dataflow/commit/529a4d884b75e5f2d3c7c57672948911dab33474))
* **dataflow:** route agent checkpoints through canonical bindings ([2185a94](https://github.com/wippyai/dataflow/commit/2185a94eaccb211016b5d5c057df7943f0e9fd55))
* Define new param `web_host_origin_env` ([#1](https://github.com/wippyai/dataflow/issues/1)) ([0f663d9](https://github.com/wippyai/dataflow/commit/0f663d93030e2f890fe39d7ae26770192d48546f))
* Move code from userspace ([c5d4a45](https://github.com/wippyai/dataflow/commit/c5d4a452cdf23a8b1fe90ed2fe51ead60cf062ba))


### Bug Fixes

* **ci:** repair release-please auth and version bumping ([#22](https://github.com/wippyai/dataflow/issues/22)) ([b0dc2be](https://github.com/wippyai/dataflow/commit/b0dc2bebff5e46c3f237d46985f9802f9d1e350d))
* dataflow_nodes table name ([#6](https://github.com/wippyai/dataflow/issues/6)) ([7a4b4a9](https://github.com/wippyai/dataflow/commit/7a4b4a9f4ee0cfa5904841e23b10d830c03c016f))
* declare modules/imports for require() under per-chunk import scoping ([8156953](https://github.com/wippyai/dataflow/commit/81569536e0c3f242a14b903348c11c4bc71c96d2))
* improve error handling, validation, and diagnostics in flow compiler ([#7](https://github.com/wippyai/dataflow/issues/7)) ([5b6d891](https://github.com/wippyai/dataflow/commit/5b6d891c8859fdc3c409b57ce40d2fdd05f8fe6b))
* preserve agent node context ([cf30632](https://github.com/wippyai/dataflow/commit/cf30632eb067350b1de86ca15bdf9861d210d026))
* recover pending commits on orchestrator restart ([ffdc855](https://github.com/wippyai/dataflow/commit/ffdc855fa3a43ea1f0aa1ef3c4259e14f7eb3462))
* restore backward-compatible API across node, client, and func modules ([8939a59](https://github.com/wippyai/dataflow/commit/8939a599bc568bb5f059651f348ee336eedceed1))
* restore parallel node BC with on_error/filter/unwrap config API ([3e3e876](https://github.com/wippyai/dataflow/commit/3e3e87693b713506cd93b04978b47971332db1f5))
