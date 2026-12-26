# Verification issues

## macOS SDK compatibility

- **Task** T06
- **Error** The installed SDK predates the Swift speech interfaces used by the existing macOS bridge. The machine-health check also reported memory pressure.
- **Attempted** Verified the local SDK, checked the project build requirements and prepared an isolated SDK 26 verification workflow.
- **Status** Resolved using the isolated SDK 26.5 runner. Compilation, tests, Clippy and installation passed after the test repairs in [events 1–5](implementation.md#event-1).

## History visibility after submission

- **Task** T02
- **Error** A successful submission preceded its attributable user item in the history API.
- **Attempted** Reproduced twice in the isolated CLI. Verified that changes to the original record provide a signal to check the API. See [event 2](implementation.md#event-2).
- **Status** The user approved a file-specific kqueue watch after the default file event stream missed an append while its writer remained open. See [event 3](implementation.md#event-3). Regression tests passed, including two writes with an open writer. The first live Feishu request received the matching start receipt. The second run identified a confirmation timing issue. [Event 8](implementation.md#event-8) supersedes the earlier file notification approach.

## Missing Feishu result after a real idle turn

- **Task** T04 and T07
- **Observed** The original thread received the first message. Its start receipt never reached the operator. A distinct later message followed the working path.
- **Evidence** [Live observations](live-results.md) and [event 6](implementation.md#event-6).
- **Status** Resolved. Both final notifications arrived in the second, third, [fourth](live-results.md#fourth-full-exercise-on-9a915df3), [fifth](live-results.md#fifth-full-exercise-on-e8328876), [sixth](live-results.md#sixth-full-exercise-on-d045c6af), [seventh](live-results.md#seventh-full-exercise-on-4ce94e51), [eighth](live-results.md#eighth-full-exercise-on-8e8f6f0f), [ninth](live-results.md#ninth-full-exercise-on-0cc1b000), [tenth](live-results.md#tenth-full-exercise-on-a4a0ef79), [eleventh](live-results.md#eleventh-full-exercise-on-bc736147) and [thirteenth](live-results.md#thirteenth-exercise-on-ed97becb) exercises. See [event 11](implementation.md#event-11).

## History not visible on the last file change

- **Tasks** T02, T04, T06 and T07
- **Observed** Both new inputs were confirmed later on their original threads. Their Feishu notifications arrived but indicated uncertainty. A missing notification and an inconclusive receipt are distinct failure modes.
- **Evidence** [Second Mac run](live-results.md#second-full-exercise-on-1c3cd3a3) and [event 8](implementation.md#event-8).
- **Status** Resolved with the operator-approved bounded checks and separate provisional receipt. Both confirmed results matched the actual new turns in the [third](live-results.md#third-full-exercise-on-9d8b2d8b), [fourth](live-results.md#fourth-full-exercise-on-9a915df3), [fifth](live-results.md#fifth-full-exercise-on-e8328876), [sixth](live-results.md#sixth-full-exercise-on-d045c6af), [seventh](live-results.md#seventh-full-exercise-on-4ce94e51), [eighth](live-results.md#eighth-full-exercise-on-8e8f6f0f), [ninth](live-results.md#ninth-full-exercise-on-0cc1b000), [tenth](live-results.md#tenth-full-exercise-on-a4a0ef79), [eleventh](live-results.md#eleventh-full-exercise-on-bc736147) and [thirteenth](live-results.md#thirteenth-exercise-on-ed97becb) exercises.

## Empty status after the Dev workspace lost its owner file

- **Task** T07
- **Observation** On 2026-12-25, the first exercise on ed97becb returned no agents. The two clients were open. Both threads had finished turns, were present in the loaded list and remained idle. No input was submitted. The profile index and both binding records were present. The profile's isolated temporary workspace had lost its required owner file. Only a partial Git directory remained. The directory had changed during the idle interval. The process responsible was not identified.
- **Cause** The existing Dev profile reader requires an owner file matching the profile and worktree. Without it, native binding validation excludes these Dev records from the Feishu list before the Codex lookup. The requirement in DEC-001 to reject an unverified Dev binding still applies. The reader in `src-tauri/src/development/session.rs` is unchanged from the baseline.
- **Action** Stopped only the test clients and dedicated services, retained the old index and session history, and ran the existing Dev preparation command with a fresh index. Verified the new private workspace, Git root, owner, both bindings and identical installed binary. Started a separate timed exercise. No ownership check was relaxed. The original exercise does not count toward acceptance.
- **Status** The [thirteenth exercise](live-results.md#thirteenth-exercise-on-ed97becb) passed with the new Dev workspace. If a temporary workspace loses its owner file again, the Dev profile still requires fresh preparation.
