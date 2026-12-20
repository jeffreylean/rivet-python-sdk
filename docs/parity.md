# Parity with the TypeScript SDK

This document compares this SDK with rivetkit 3.1.4 for TypeScript, the SDK that Rivet ships for Node. Each table lists the TypeScript capabilities of one area, one per row, with the Python equivalent and a status. Both SDKs run on `rivetkit-core` 3.1.4, so where the actor runtime is core's work, both behave the same.

The comparison covers actors, their hooks and context, connections, plain HTTP and WebSockets, schedules, SQL, forks, the client, the registry and the host process, logging, metrics and tracing, values on the wire, and packaging. Members that only this SDK has, such as `ctx.stop_with_error` from Rivet's Rust SDK, have no row.

## Status words

| Status | Meaning |
| --- | --- |
| PARITY | Python has the capability, and it behaves as in TypeScript. Names follow Python's conventions, such as `on_create` for `onCreate`. |
| DIVERGENCE | Python has the capability with another shape or behavior. The reason column says why in one sentence. |
| EXCLUDED | Python leaves the capability out on purpose. The reason column says why. |
| NOT DONE | Python lacks the capability. The reason column says why. [Known gaps](#known-gaps) lists every such row. |

A row is EXCLUDED for one of these reasons:

- Rivet 3 deprecates it.
- It adds little for a Python program, and the row says what to use instead.
- Rivet engine 3.1.4 or TypeScript 3.1.4 does not support it, so neither SDK can offer it.
- It applies only to a JavaScript host, such as a browser, Node's worker threads, or Next.js.
- TypeScript exports it but never uses it.

The Evidence column names a test that proves a PARITY or DIVERGENCE row, as `file::test`. Tests under `tests/engine/` run against a real Rivet engine 3.1.4. When no test fits, the column names the file and the symbol that does the work.

## Out of scope

Rivet 3 deprecates these features, so this SDK has none of them and the tables list them only where TypeScript still takes an option for them:

- Actor state: `c.state`, `createState`, `onStateChange`, `saveState`, `stateSaveInterval`.
- Connection state: `conn.state`, `createConnState`, `createConnStateTimeout`.
- KV: `c.kv`.
- Queues: `c.queue`, `handle.send`, `conn.send` to a queue, `queues`, `maxQueueSize`, `maxQueueMessageSize`.
- The plain `run` handler.
- `preventSleep`, `setPreventSleep` and `noSleep`.

Workflows, durable agents, agent-os and dynamic actors are out of scope too. Keep durable data in the actor's SQLite database, as Rivet's deprecation notes advise.

## Path prefixes

| Prefix | Path |
| --- | --- |
| `ts/` | `rivetkit-typescript/packages/rivetkit/src/` in Rivet's repository at release 3.1.4 |
| `napi/` | `rivetkit-typescript/packages/rivetkit-napi/src/`, the Node binding of core |
| `pkg/` | `rivetkit-typescript/packages/` |
| `core/` | `src/` of the `rivetkit-core` 3.1.4 crate |
| `engine/` | `engine/packages/` in Rivet's repository at release 3.1.4 |

Paths without a prefix are relative to this repository. A reference into this repository names a file and a symbol, such as `python/rivetkit/actor.py` `Actor.on_wake`, and never a line, because lines move with every change. A reference into Rivet's sources names a line, because release 3.1.4 does not change. `tests/test_parity_doc.py` fails when a test, a file or a symbol that this document cites no longer exists.

## Defining actors and options

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `actor({...})`, validated when defined (`ts/actor/definition.ts:180`) | A subclass of `Actor`, given to `Registry.register(name, cls, options)` (`python/rivetkit/actor.py` `Actor`) | DIVERGENCE | An actor is a class, in the style of Cloudflare's Python SDK, and its options come with the registration. | `tests/test_registry.py::test_register_accepts_a_valid_actor` |
| Durations in milliseconds (`ts/actor/config.ts:1324`) | Seconds as a number, or a `datetime.timedelta` (`python/rivetkit/actor.py` `ActorOptions.sleep_timeout`) | DIVERGENCE | Seconds and `timedelta` are Python's units for time. | `tests/test_registry.py::test_timedelta_options_keep_their_value_and_reach_core_in_milliseconds` |
| `options.name` (`ts/actor/config.ts:1299`) | `ActorOptions.name` (`python/rivetkit/actor.py` `ActorOptions.name`) | PARITY | | `tests/test_registry.py::test_name_and_icon_are_strings_that_are_not_empty` |
| `options.icon` (`ts/actor/config.ts:1301`) | `ActorOptions.icon` (`python/rivetkit/actor.py` `ActorOptions.icon`) | PARITY | | `tests/engine/test_gateway_appearance.py::test_engine_3_1_4_lists_the_actor_name_without_its_display_name_and_icon` |
| `options.canHibernateWebSocket` as a boolean (`ts/actor/config.ts:1309`) | `ActorOptions.can_hibernate_websocket` (`python/rivetkit/actor.py` `ActorOptions.can_hibernate_websocket`) | PARITY | | `tests/engine/test_gateway_hibernation.py::test_the_option_makes_websocket_connections_hibernatable` |
| `options.canHibernateWebSocket` as a function (`ts/registry/native.ts:4075`) | none | DIVERGENCE | Python takes a `bool` only, and TypeScript 3.1.4 never passes the function to core, so both SDKs behave the same. | `python/rivetkit/actor.py` `ActorOptions.can_hibernate_websocket` |
| `options.sleepTimeout` (`ts/actor/config.ts:1345`) | `ActorOptions.sleep_timeout` (`python/rivetkit/actor.py` `ActorOptions.sleep_timeout`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_an_actor_with_a_one_second_sleep_timeout_sleeps_by_itself` |
| `options.sleepGracePeriod` (`ts/actor/config.ts:1330`) | `ActorOptions.sleep_grace_period` (`python/rivetkit/actor.py` `ActorOptions.sleep_grace_period`) | PARITY | | `tests/test_registry.py::test_options_default_to_core_defaults_and_the_node_adapter_limits` |
| `options.onMigrateTimeout` (`ts/actor/config.ts:1329`) | `ActorOptions.on_migrate_timeout` (`python/rivetkit/actor.py` `ActorOptions.on_migrate_timeout`) | PARITY | | `tests/test_runtime.py::test_on_migrate_past_on_migrate_timeout_fails_the_start_with_callback_timed_out` |
| `options.actionTimeout` (`ts/actor/config.ts:1340`) | `ActorOptions.action_timeout` (`python/rivetkit/actor.py` `ActorOptions.action_timeout`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_an_action_past_action_timeout_is_408_and_the_actor_keeps_serving` |
| `options.onBeforeConnectTimeout` (`ts/actor/config.ts:1327`) | `ActorOptions.on_before_connect_timeout` (`python/rivetkit/actor.py` `ActorOptions.on_before_connect_timeout`) | PARITY | | `tests/engine/test_gateway_connections.py::test_on_before_connect_past_its_limit_rejects_with_callback_timed_out` |
| `options.onConnectTimeout` (`ts/actor/config.ts:1328`) | `ActorOptions.on_connect_timeout` (`python/rivetkit/actor.py` `ActorOptions.on_connect_timeout`) | PARITY | | `tests/test_connections.py::test_on_disconnect_past_on_connect_timeout_is_cancelled_logged_and_done` |
| `options.maxSchedules` (`ts/actor/config.ts:1349`) | `ActorOptions.max_schedules` (`python/rivetkit/actor.py` `ActorOptions.max_schedules`) | PARITY | | `tests/engine/test_gateway_schedule.py::test_a_schedule_past_max_schedules_fails_until_one_is_cancelled` |
| `vars`, `createVars`, `options.createVarsTimeout` (`ts/actor/config.ts:1417`) | Instance attributes, set in `__init__` or `on_wake` (`python/rivetkit/actor.py` `Actor.__init__`) | DIVERGENCE | One instance of the class lives for each start of an actor, so its fields are its in-memory data. | `tests/engine/test_gateway_actions.py::test_two_keys_do_not_share_in_memory_fields` |
| `actionInputSchemas` (`ts/actor/config.ts:1402`) | Validation inside the action | DIVERGENCE | Python has no standard schema interface like TypeScript's Standard Schema, so an action checks its input and raises `UserError`. | `tests/test_example.py::test_the_counter_refuses_an_amount_that_is_not_positive` |
| `connParamsSchema` (`ts/actor/config.ts:1410`) | Validation inside `on_before_connect` | DIVERGENCE | As for action input, the hook checks the params and raises to refuse the connection. | `tests/test_example.py::test_the_chat_room_refuses_a_connection_without_a_name` |
| `events` schemas, checked by `broadcast` and `conn.send` (`ts/actor/config.ts:1411`) | none | DIVERGENCE | As for action input, the actor builds valid event payloads itself. | `python/rivetkit/context.py` `ActorContext.broadcast` |
| `options.connectionLivenessTimeout`, `options.connectionLivenessInterval` (`ts/actor/config.ts:1341`) | none | EXCLUDED | Core 3.1.4 stores both and never reads them, so neither would change anything. | |
| `options.noSleep` (`ts/actor/config.ts:1344`) | none | EXCLUDED | Deprecated in Rivet 3. | |
| `state`, `createState`, `connState`, `createConnState`, `onStateChange` (`ts/actor/config.ts:1413`) | none | EXCLUDED | Deprecated in Rivet 3. | |
| `options.createConnStateTimeout`, `options.stateSaveInterval`, `options.onDestroyTimeout`, `options.waitUntilTimeout` (`ts/actor/config.ts:1326`) | none | EXCLUDED | Deprecated in Rivet 3. | |
| `queues`, `options.maxQueueSize`, `options.maxQueueMessageSize` (`ts/actor/config.ts:1412`) | none | EXCLUDED | Deprecated in Rivet 3. | |
| `options.preloadMaxWorkflowBytes`, `options.preloadMaxConnectionsBytes` (`ts/actor/config.ts:1356`) | none | EXCLUDED | Deprecated in Rivet 3. | |
| `run` (`ts/actor/config.ts:1393`) | none | EXCLUDED | Deprecated in Rivet 3. | |

## Lifecycle hooks

`onFork` is under [Fork](#fork).

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `onMigrate(c, isNew)` (`ts/actor/config.ts:1656`) | `on_migrate(self, is_new)` (`python/rivetkit/actor.py` `Actor.on_migrate`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_on_migrate_is_told_whether_the_start_is_the_actor_first` |
| `onMigrate` runs outside a transaction, through core's `run_migration` (`napi/napi_actor_events.rs:311`) | The same (`python/rivetkit/_runtime.py` `run_actor`) | PARITY | | `tests/test_runtime.py::test_on_migrate_runs_outside_any_transaction_before_ready` |
| A stop during `onMigrate` ends the start, and a destroy then runs `onDestroy` (`napi/napi_actor_events.rs:195`) | The same | DIVERGENCE | Python cancels the `on_migrate` coroutine, where TypeScript hands the hook a cancel token and leaves the stop to it. Engine 3.1.4 holds a destroy until the start ends, so only fakes cover the destroy path. | `tests/test_runtime.py::test_a_stop_during_on_migrate_cancels_it_and_a_destroy_runs_on_destroy` |
| `onCreate(c, input)` (`ts/actor/config.ts:1629`) | `on_create(self, input)` (`python/rivetkit/actor.py` `Actor.on_create`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_on_create_gets_the_input_once_and_on_wake_runs_on_every_start` |
| The actor counts as created right after `onCreate` (`napi/napi_actor_events.rs:342`) | The same (`python/rivetkit/_runtime.py` `run_actor`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_a_start_that_fails_after_on_create_does_not_run_on_create_again` |
| `onWake(c)` (`ts/actor/config.ts:1721`) | `on_wake(self)` (`python/rivetkit/actor.py` `Actor.on_wake`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_on_create_gets_the_input_once_and_on_wake_runs_on_every_start` |
| `onCreate` has 5 seconds and `onWake` 30 (`napi/actor_factory.rs:482`) | The same | PARITY | | `tests/test_runtime.py::test_start_hooks_have_the_node_binding_limits` |
| A start hook past its limit fails the start with `actor/callback_timed_out` (`napi/napi_actor_events.rs:1007`) | The same (`python/rivetkit/_runtime.py` `_callback_timed_out`) | DIVERGENCE | The message and the `callback_name` metadata name the Python hook, such as `on_create`, where TypeScript writes `onCreate`. | `tests/test_runtime.py::test_a_start_hook_past_its_limit_fails_the_start_with_callback_timed_out` |
| A hook that raises during a start fails the start (`napi/napi_actor_events.rs:145`) | The same | PARITY | | `tests/test_runtime.py::test_a_failing_start_hook_fails_the_start_with_its_cause_and_is_logged` |
| `onSleep(c)` (`ts/actor/config.ts:1744`) | `on_sleep(self)` (`python/rivetkit/actor.py` `Actor.on_sleep`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_ctx_sleep_runs_on_sleep_and_the_next_call_wakes_the_actor` |
| `onDestroy(c)` (`ts/actor/config.ts:1637`) | `on_destroy(self)` (`python/rivetkit/actor.py` `Actor.on_destroy`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_ctx_destroy_runs_on_destroy_then_get_or_create_makes_a_new_empty_actor` |
| `onSleep` and `onDestroy` end at the shutdown deadline (`napi/napi_actor_events.rs:764`) | The same | PARITY | | `tests/test_runtime.py::test_the_shutdown_deadline_cancels_a_running_cleanup_hook_and_answers_done` |

## Actions

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `actions: { name: (c, ...args) => ... }` (`ts/actor/config.ts:1401`) | Methods marked `@action` (`python/rivetkit/actor.py` `action`) | DIVERGENCE | An action is a method of the actor class. | `tests/test_runtime.py::test_sync_and_async_actions_reply_with_their_values` |
| Nested action groups, called by dotted names (`ts/actor/actions.ts:98`) | `@action(name="users.add")` | DIVERGENCE | A method gets any wire name, dotted names included, from `@action(name=...)`. | `tests/test_runtime.py::test_wire_name_override` |
| Two actions with one name are refused (`ts/actor/actions.ts:114`) | The same | PARITY | | `tests/test_registry.py::test_register_rejects_two_actions_with_one_wire_name` |
| An unknown action fails with `actor/action_not_found` (`ts/registry/native.ts:5674`) | The same | PARITY | | `tests/engine/test_gateway_actions.py::test_unknown_action_is_404_action_not_found` |
| Each action runs on its own, beside the others (`napi/napi_actor_events.rs:491`) | The same | PARITY | | `tests/test_runtime.py::test_actions_interleave_at_each_await` |
| Arguments that are not an array arrive as one argument (`ts/registry/native.ts:915`) | The same | PARITY | | `tests/test_codec.py::test_decode_args_follows_decode_positional` |
| `onBeforeActionResponse(c, name, args, output)` (`ts/actor/config.ts:1940`) | `on_before_action_response(self, name, args, output)` (`python/rivetkit/actor.py` `Actor.on_before_action_response`) | PARITY | | `tests/engine/test_gateway_action_response.py::test_the_hook_replaces_the_output_with_what_it_returns` |
| A scheduled run passes its fire info as an extra last argument (`ts/registry/native.ts:5695`) | `ctx.scheduled_fire` only | DIVERGENCE | The action gets exactly the arguments that were scheduled, so its signature does not change with the caller. | `tests/engine/test_gateway_schedule.py::test_after_runs_the_action_with_its_args_and_the_fire_info` |
| Actions run through the shutdown grace period, and one still running at the end fails with `actor/stopping` (`napi/napi_actor_events.rs:942`) | The same | PARITY | | `tests/test_runtime.py::test_unfinished_actions_fail_with_actor_stopping_when_the_channel_closes` |
| `RivetError(group, code, message, { metadata })` (`ts/actor/errors.ts:142`) | `RivetError(group, code, message, metadata=...)` (`python/rivetkit/errors.py` `RivetError`) | PARITY | | `tests/test_errors.py::test_metadata_that_is_not_json_fails_where_the_error_is_built` |
| `RivetError` options `public` and `statusCode` (`ts/actor/errors.ts:10`) | none | DIVERGENCE | Core 3.1.4 decides from the group and the code whether an error is public and which HTTP status it gets, so an actor has nothing to set. | `python/rivetkit/errors.py` `RivetError.__init__` |
| `RivetError` option `cause` (`ts/actor/errors.ts:10`) | `raise ... from` | DIVERGENCE | Python chains exceptions with `raise ... from`. | `python/rivetkit/errors.py` `RivetError` |
| `ActorError`, another name for `RivetError` (`ts/actor/errors.ts:191`) | `RivetError` (`python/rivetkit/errors.py` `RivetError`) | DIVERGENCE | Python keeps one name for the class, so an actor raises `RivetError` and a client catches `RivetError`. | `tests/engine/test_gateway_client.py::test_a_non_public_error_arrives_as_rivet_error_without_its_text` |
| `UserError(message, { code, metadata })` (`ts/actor/errors.ts:193`) | `UserError(message, code=..., metadata=...)` (`python/rivetkit/errors.py` `UserError`) | PARITY | | `tests/engine/test_gateway_actions.py::test_user_error_is_400_with_code_and_metadata` |
| Any other error reaches the client as `internal_error` (`core/error.rs:23`) | The same | PARITY | | `tests/engine/test_gateway_actions.py::test_plain_exception_is_500_internal_error_without_its_text` |
| An error is logged with its stack (`ts/common/utils.ts:55`) | The same, with the traceback | PARITY | | `tests/test_runtime.py::test_plain_exception_fails_the_reply_and_logs_its_traceback` |

## Connections and events

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `onBeforeConnect(c, params)` (`ts/actor/config.ts:1851`) | `on_before_connect(self, params)` (`python/rivetkit/actor.py` `Actor.on_before_connect`) | PARITY | | `tests/engine/test_gateway_connections.py::test_on_before_connect_rejects_a_websocket_with_its_error` |
| `onConnect(c, conn)` (`ts/actor/config.ts:1873`) | `on_connect(self, conn)` (`python/rivetkit/actor.py` `Actor.on_connect`) | PARITY | | `tests/test_connections.py::test_connection_hooks_run_in_order_with_their_arguments` |
| `onDisconnect(c, conn)` (`ts/actor/config.ts:1905`) | `on_disconnect(self, conn)` (`python/rivetkit/actor.py` `Actor.on_disconnect`) | PARITY | | `tests/engine/test_gateway_connections.py::test_a_kicked_client_is_closed_and_on_disconnect_runs_for_it` |
| `onDisconnect` has `onConnectTimeout`, and no limit at sleep or destroy (`napi/napi_actor_events.rs:725`) | The same | PARITY | | `tests/test_connections.py::test_on_disconnect_at_shutdown_runs_past_on_connect_timeout` |
| At shutdown, each connection closes in a task of its own (`napi/napi_actor_events.rs:808`) | The same | PARITY | | `tests/test_connections.py::test_the_transport_of_a_connection_closed_at_shutdown_closes_before_on_disconnect` |
| `c.request` in `onBeforeConnect` and `onConnect` (`ts/actor/config.ts:462`) | `ctx.request` (`python/rivetkit/context.py` `ActorContext.request`) | PARITY | | `tests/engine/test_gateway_connections.py::test_the_connection_hooks_see_the_request_and_on_connect_the_connection` |
| `c.conn` in `onConnect`, `onDisconnect` and the subscribe check (`ts/registry/native.ts:3997`) | `ctx.conn` (`python/rivetkit/context.py` `ActorContext.conn`) | PARITY | | `tests/test_connections.py::test_each_connection_hook_sees_its_connection_and_request_as_in_the_node_adapter` |
| `c.conn` in an action (`ts/actor/config.ts:546`) | `ctx.conn` (`python/rivetkit/context.py` `ActorContext.conn`) | PARITY | | `tests/test_connections.py::test_two_actions_running_at_once_each_see_their_own_caller` |
| `events.<name>.canSubscribe`, which refuses with `forbidden` (`ts/registry/native.ts:5335`) | `on_subscribe(self, conn, event_name)` (`python/rivetkit/actor.py` `Actor.on_subscribe`) | DIVERGENCE | One hook covers every event and raises to refuse, so the client gets the code of the error it raised. | `tests/engine/test_gateway_events.py::test_on_subscribe_refuses_one_event_and_allows_another` |
| Without a subscribe check, any subscription is allowed (`napi/napi_actor_events.rs:746`) | The same | PARITY | | `tests/test_connections.py::test_connection_events_are_done_when_the_hooks_are_not_overridden` |
| `c.conns` (`ts/actor/config.ts:446`) | `ctx.conns` (`python/rivetkit/context.py` `ActorContext.conns`) | PARITY | | `tests/engine/test_gateway_connections.py::test_both_clients_are_in_conns_until_one_leaves` |
| `conn.id` (`ts/actor/config.ts:394`) | `Conn.id` (`python/rivetkit/conn.py` `Conn.id`) | PARITY | | `tests/test_connections.py::test_ctx_conns_is_read_only_and_conns_of_one_connection_are_equal` |
| `conn.params` (`ts/actor/config.ts:395`) | `Conn.params` (`python/rivetkit/conn.py` `Conn.params`) | PARITY | | `tests/engine/test_gateway_client.py::test_params_reach_on_before_connect_and_the_connection` |
| `conn.isHibernatable` (`ts/actor/config.ts:398`) | `Conn.hibernatable` (`python/rivetkit/conn.py` `Conn.hibernatable`) | DIVERGENCE | The property drops the `is` of TypeScript's name. | `tests/engine/test_gateway_hibernation.py::test_the_option_makes_websocket_connections_hibernatable` |
| `conn.send(name, ...args)` (`ts/actor/config.ts:399`) | `Conn.send(event, *args)` (`python/rivetkit/conn.py` `Conn.send`) | PARITY | | `tests/engine/test_gateway_events.py::test_conn_send_reaches_only_its_connection` |
| `conn.disconnect(reason?)` (`ts/actor/config.ts:400`) | `await Conn.disconnect(reason=None)` (`python/rivetkit/conn.py` `Conn.disconnect`) | PARITY | | `tests/engine/test_gateway_websocket.py::test_disconnecting_the_connection_from_an_action_closes_the_socket` |
| `c.broadcast(name, ...args)` (`ts/actor/config.ts:465`) | `ctx.broadcast(event, *args)` (`python/rivetkit/context.py` `ActorContext.broadcast`) | PARITY | | `tests/engine/test_gateway_events.py::test_a_subscribed_client_receives_a_broadcast_as_an_event` |
| WebSockets stay open while the actor sleeps (`ts/actor/config.ts:1309`) | The same, through core | EXCLUDED | Engine 3.1.4 closes every WebSocket when its actor sleeps, for both SDKs. Only fakes cover the path where they stay open. | `tests/engine/test_gateway_hibernation.py::test_engine_3_1_4_closes_a_hibernatable_socket_at_sleep` |
| A hibernatable message's index, `rivetMessageIndex` (`ts/registry/native.ts:2628`) | none | EXCLUDED | It numbers the messages of a WebSocket that stays open while the actor sleeps. Engine 3.1.4 closes every WebSocket when its actor sleeps, so no message ever needs the index. | `tests/engine/test_gateway_hibernation.py::test_engine_3_1_4_closes_a_hibernatable_socket_at_sleep` |
| `conn.state` (`ts/actor/config.ts:397`) | none | EXCLUDED | Deprecated in Rivet 3. | |

## Plain HTTP and WebSocket

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `onRequest(c, request)` (`ts/actor/config.ts:1967`) | `on_request(self, request)` (`python/rivetkit/actor.py` `Actor.on_request`) | PARITY | | `tests/engine/test_gateway_http.py::test_get_and_post_reach_on_request_and_the_response_comes_back` |
| Without `onRequest`, a request gets HTTP 404 (`ts/registry/native.ts:5387`) | The same | PARITY | | `tests/engine/test_gateway_http.py::test_an_actor_without_on_request_answers_404` |
| The request is a web `Request` (`ts/actor/config.ts:1967`) | `rivetkit.Request` (`python/rivetkit/http.py` `Request`) | DIVERGENCE | A read-only object with `url` as path and query, `path`, the decoded `query`, `headers`, and Starlette's async `body()`, `text()`, `json()` and `stream()`, since Python has no standard `Request` type. | `tests/test_http.py::test_a_request_splits_its_url_into_path_and_decoded_query` |
| The request drops `x-rivet-internal-original-request-url`, which the TypeScript client sends with the URL it was given (`ts/registry/native-http.ts:48`) | The same, for plain requests, WebSockets and the connection hooks (`src/http.rs` `ORIGINAL_REQUEST_URL`) | PARITY | | `src/http.rs` `python_never_sees_the_original_url_header_of_the_typescript_client` |
| The answer is a web `Response` (`ts/actor/config.ts:1967`) | `rivetkit.Response(body, json=..., status=..., headers=...)` (`python/rivetkit/http.py` `Response`) | DIVERGENCE | As for the request, Python has no standard `Response` type. | `tests/test_http.py::test_a_response_encodes_its_body_and_sets_a_content_type_only_when_none_was_given` |
| A response body streams as the actor writes it (`ts/registry/native-http.ts:102`) | An async iterable body | PARITY | | `tests/engine/test_gateway_http.py::test_a_streamed_reply_arrives_in_pieces` |
| A request body streams to the actor (`ts/registry/native-http.ts:45`) | `request.stream()`, and `body()` for the whole body (`python/rivetkit/http.py` `Request.body`) | DIVERGENCE | A body cut off by the request's signal, as when the actor starts to shut down, raises `ClientDisconnect`, and a read after `on_request` returned raises `RuntimeError`, where TypeScript's read waits for the gateway and then ends quietly, so a cut body is never taken as whole. | `tests/engine/test_gateway_http.py::test_a_body_reaches_on_request_while_the_client_still_sends_it` |
| `onRequest` has the action timeout (`napi/napi_actor_events.rs:562`) | The same | PARITY | | `tests/engine/test_gateway_http.py::test_on_request_past_the_action_timeout_answers_408` |
| A request is a connection, so the connection hooks run around it (`ts/registry/native.ts:5475`) | The same | PARITY | | `tests/engine/test_gateway_http.py::test_params_reach_on_before_connect_and_the_hooks_run_once_around_the_request` |
| A request carries an abort signal (`core/registry/http.rs:688`) | `Request.signal` | PARITY | | `tests/test_requests.py::test_request_signal_fires_when_the_request_aborts` |
| `onWebSocket(c, websocket)` with event listeners (`ts/actor/config.ts:1991`) | `on_websocket(self, websocket)`, which reads with `recv()` or `async for` (`python/rivetkit/actor.py` `Actor.on_websocket`) | DIVERGENCE | The handler pulls messages, and the socket closes when it returns, as is usual for `asyncio` code. | `tests/engine/test_gateway_websocket.py::test_text_and_binary_messages_echo` |
| Without `onWebSocket`, the socket opens and nothing answers it (`napi/napi_actor_events.rs:647`) | The socket closes at once with 1011 and `actor.not_configured` | DIVERGENCE | Python refuses a socket that no handler would ever read, so the client learns at once. | `tests/engine/test_gateway_websocket.py::test_an_actor_without_on_websocket_closes_with_1011` |
| A handler that throws closes the socket with 1011 and `group.code` (`core/registry/websocket.rs:697`) | The same | PARITY | | `tests/engine/test_gateway_websocket.py::test_a_handler_that_raises_closes_with_1011` |
| The actor is held awake only while a message listener runs (`ts/registry/native.ts:3571`) | Only from a `recv()` that returned until the next one | PARITY | | `tests/engine/test_gateway_websocket.py::test_a_push_loop_does_not_hold_the_actor_sleep` |
| `c.request` in `onWebSocket` | `websocket.request` (`python/rivetkit/websocket.py` `WebSocket.request`) | PARITY | | `tests/engine/test_gateway_websocket.py::test_the_actor_can_send_before_it_reads_and_sees_the_request` |

## Schedules and cron

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `c.schedule.after(duration, action, ...args)` (`ts/actor/config.ts:129`) | `await ctx.schedule.after(delay, action, *args)` (`python/rivetkit/schedule.py` `Schedule.after`) | DIVERGENCE | The delay is seconds or a `timedelta`. | `tests/engine/test_gateway_schedule.py::test_after_runs_the_action_with_its_args_and_the_fire_info` |
| `c.schedule.at(timestamp, action, ...args)` (`ts/actor/config.ts:134`) | `await ctx.schedule.at(when, action, *args)` (`python/rivetkit/schedule.py` `Schedule.at`) | DIVERGENCE | The time is Unix seconds or a `datetime` with a timezone. | `tests/engine/test_gateway_schedule.py::test_at_runs_the_action_at_a_unix_time` |
| `c.schedule.cancel(id)` (`ts/actor/config.ts:135`) | `await ctx.schedule.cancel(id)` (`python/rivetkit/schedule.py` `Schedule.cancel`) | PARITY | | `tests/engine/test_gateway_schedule.py::test_a_cancelled_schedule_never_runs` |
| `c.schedule.get(id)`, `c.schedule.list()` (`ts/actor/config.ts:136`) | `await ctx.schedule.get(id)`, `await ctx.schedule.list()` (`python/rivetkit/schedule.py` `Schedule.get`) | PARITY | | `tests/engine/test_gateway_schedule.py::test_get_and_list_show_a_pending_schedule_and_get_gives_none_after_it_ran` |
| `c.scheduledFire` (`ts/actor/config.ts:545`) | `ctx.scheduled_fire` (`python/rivetkit/context.py` `ActorContext.scheduled_fire`) | PARITY | | `tests/engine/test_gateway_schedule.py::test_a_client_call_of_a_scheduled_action_sees_no_fire_info` |
| `c.cron.set({ name, expression, action, args, timezone, maxHistory })` (`ts/actor/config.ts:162`) | `await ctx.cron.set(name, expression, action, *, args, timezone, max_history)` (`python/rivetkit/schedule.py` `Cron.set`) | DIVERGENCE | The name, the expression and the action are positional, and the rest are keyword arguments, in place of one options object. | `tests/engine/test_gateway_cron.py::test_set_shows_a_cron_job_until_it_is_deleted` |
| `c.cron.every({ name, interval, action, args, maxHistory })` (`ts/actor/config.ts:163`) | `await ctx.cron.every(name, interval, action, *, args, max_history)` (`python/rivetkit/schedule.py` `Cron.every`) | DIVERGENCE | As for `set`, and the interval is seconds or a `timedelta`. | `tests/engine/test_gateway_cron.py::test_every_shows_its_job_and_runs_it_with_its_args_and_fire_info` |
| `c.cron.get(name)`, `c.cron.list()`, `c.cron.delete(name)` (`ts/actor/config.ts:164`) | `await ctx.cron.get(name)`, `list()`, `delete(name)` (`python/rivetkit/schedule.py` `Cron.get`) | PARITY | | `tests/test_schedule.py::test_list_gives_every_job_and_delete_removes_one` |
| `c.cron.history(name, { limit })` (`ts/actor/config.ts:167`) | `await ctx.cron.history(name, limit=None)` (`python/rivetkit/schedule.py` `Cron.history`) | PARITY | | `tests/test_schedule.py::test_history_gives_each_run_in_seconds_and_rebuilds_the_error_it_failed_with` |
| Times in `ScheduledEventInfo`, `CronJobInfo`, `CronFire` and `ScheduledFireInfo` are milliseconds (`ts/actor/config.ts:171`) | Unix seconds as `float` (`python/rivetkit/schedule.py` `ScheduledEventInfo.run_at`) | DIVERGENCE | Python gives times as Unix seconds, as `time.time()` does. | `tests/test_schedule.py::test_a_job_that_ran_gives_its_last_run_in_seconds` |

## SQL

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `c.db`, given with `db: db()` (`ts/actor/config.ts:1418`) | `ctx.sql` on every actor (`python/rivetkit/context.py` `ActorContext.sql`) | DIVERGENCE | SQLite is a Python actor's only durable storage, so every actor has its database without opting in. | `tests/engine/test_gateway_sql.py::test_counter_persists_across_a_host_restart` |
| `db.execute(sql, ...args)` returns the rows (`ts/common/database/mod.ts:117`) | `await ctx.sql.execute(sql, *params)` returns a `SqlResult` (`python/rivetkit/sql.py` `Sql.execute`) | DIVERGENCE | The result is a sequence of the rows that also has `columns`, `changes` and `last_insert_row_id`. | `tests/engine/test_gateway_sql.py::test_insert_reports_changes_and_last_insert_row_id` |
| `db.execute(sql, { name: value })` binds named parameters (`ts/common/database/mod.ts:148`) | `await ctx.sql.execute(sql, {"name": value})` | PARITY | | `tests/engine/test_gateway_sql.py::test_named_bindings_round_trip_bytes_a_number_and_text` |
| `db.execute(sql)` with several statements runs them all (`ts/common/database/mod.ts:171`) | `await ctx.sql.execute_script(sql)` (`python/rivetkit/sql.py` `Sql.execute_script`) | DIVERGENCE | `execute` returns the result of one statement and refuses SQL that holds more, so several statements go through `execute_script`, which returns nothing. | `tests/engine/test_gateway_sql.py::test_a_script_runs_every_statement` |
| `db.transaction(callback, { name, timeout })` (`ts/common/database/config.ts:262`) | `async with ctx.sql.transaction(name=..., timeout=...)` (`python/rivetkit/sql.py` `Sql.transaction`) | DIVERGENCE | A transaction is an `async with` block, in place of a callback. | `tests/engine/test_gateway_sql.py::test_a_transaction_that_raises_leaves_no_row` |
| `db({ onMigrate })` runs in the `rivetkit-migration` transaction (`ts/common/database/mod.ts:337`) | The actor's `on_migrate`, with no transaction | DIVERGENCE | Python has one migration hook. To apply statements together, it opens `ctx.sql.transaction()` itself. | `tests/test_runtime.py::test_on_migrate_runs_outside_any_transaction_before_ready` |
| `db.close()` (`ts/common/database/config.ts:276`) | none | DIVERGENCE | The runtime closes the database when the actor stops. | `python/rivetkit/sql.py` `Sql` |
| `db.nativeMetrics()` (`ts/common/database/config.ts:269`) | `ctx.sql.native_metrics()` returns a `SqliteNativeMetrics` or None (`python/rivetkit/sql.py` `Sql.native_metrics`) | PARITY | | `tests/engine/test_registry_settings.py::test_local_sqlite_reports_the_native_metrics_of_its_engine` |
| `db({ sqliteProfiling })` (`ts/registry/native.ts:4058`) | `ActorOptions(sqlite_profiling=SqliteProfiling(...))` (`python/rivetkit/actor.py` `ActorOptions.sqlite_profiling`) | DIVERGENCE | Python has no `db()` provider, so the settings sit in `ActorOptions`, with the slow-query threshold in seconds. | `tests/engine/test_registry_settings.py::test_sqlite_profiling_without_the_histogram_counts_each_query` |
| `sqlite: "remote"` in the registry config (`ts/registry/config/index.ts:94`) | `Registry(sqlite="remote")` (`python/rivetkit/registry.py` `Registry`) | PARITY | | `tests/engine/test_registry_settings.py::test_remote_sqlite_runs_the_sql_in_the_engine_so_there_are_no_native_metrics` |
| The Drizzle provider, `rivetkit/db/drizzle` (`ts/db/drizzle.ts:88`) | none | EXCLUDED | Drizzle is a JavaScript ORM. | |

## Fork

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `client.<actor>.fork(actorId, { key, input, params })` (`ts/client/client.ts:463`) | `await client.fork(name, actor_id, *, key, input, params)` (`python/rivetkit/client/_client.py` `Client.fork`) | PARITY | | `tests/engine/test_gateway_fork.py::test_a_fork_starts_with_the_sources_rows_runs_on_fork_and_then_diverges` |
| A fork refused during an engine upgrade is sent again (`ts/client/client.ts:479`) | The same | PARITY | | `tests/test_client.py::test_a_fork_refused_during_an_upgrade_is_sent_again` |
| `onFork(c, fork)` at the first start of a fork (`ts/actor/config.ts:1699`) | `on_fork(self, fork)` (`python/rivetkit/actor.py` `Actor.on_fork`) | PARITY | | `tests/engine/test_gateway_fork.py::test_on_fork_runs_once_even_after_the_fork_sleeps_and_wakes` |
| `onFork` has the `onCreate` limit, 5 seconds (`napi/napi_actor_events.rs:395`) | 5 seconds | PARITY | | `tests/test_runtime.py::test_start_hooks_have_the_node_binding_limits` |
| `ActorFork` with `actorId`, `key`, `forkedAt` and `input` (`ts/actor/config.ts:120`) | `Fork` (`python/rivetkit/fork.py` `Fork`) | PARITY | | `tests/engine/test_gateway_fork.py::test_a_fork_starts_with_the_sources_rows_runs_on_fork_and_then_diverges` |
| `c.forkChain` (`ts/actor/config.ts:438`) | `ctx.fork_chain` (`python/rivetkit/context.py` `ActorContext.fork_chain`) | PARITY | | `tests/engine/test_gateway_fork.py::test_fork_chain_lists_each_fork_behind_the_actor_oldest_first` |

## The actor context

`c.log` is under [Logging, metrics and tracing](#logging-metrics-and-tracing). The members for connections, schedules and SQL are under their own areas.

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `c.actorId` (`ts/actor/config.ts:431`) | `ctx.actor_id` (`python/rivetkit/context.py` `ActorContext.actor_id`) | PARITY | | `tests/test_runtime.py::test_context_identity_reaches_the_actor` |
| `c.name` (`ts/actor/config.ts:432`) | `ctx.name` (`python/rivetkit/context.py` `ActorContext.name`) | PARITY | | `tests/test_runtime.py::test_context_identity_reaches_the_actor` |
| `c.key`, with number segments as strings (`ts/registry/native.ts:1411`) | `ctx.key`, a tuple of `str` (`python/rivetkit/context.py` `ActorContext.key`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_the_actor_knows_its_namespace_and_key` |
| `c.namespace` (`ts/actor/config.ts:445`) | `ctx.namespace` (`python/rivetkit/context.py` `ActorContext.namespace`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_the_actor_knows_its_namespace_and_key` |
| `c.region` (`ts/actor/config.ts:439`) | `ctx.region` (`python/rivetkit/context.py` `ActorContext.region`) | PARITY | | `tests/test_runtime.py::test_context_identity_reaches_the_actor` |
| `c.abortSignal` (`ts/actor/config.ts:460`) | `ctx.abort_signal`, with `await wait()` (`python/rivetkit/abort.py` `AbortSignal`) | PARITY | | `tests/test_background.py::test_abort_signal_wait_returns_once_the_actor_starts_to_shut_down` |
| `c.aborted` (`ts/actor/config.ts:461`) | `ctx.aborted` (`python/rivetkit/context.py` `ActorContext.aborted`) | PARITY | | `tests/test_runtime.py::test_actions_read_aborted_and_ask_for_sleep_destroy_or_a_stop_with_an_error` |
| `c.keepAwake(promise)` (`ts/actor/config.ts:468`) | `ctx.keep_awake(awaitable)` (`python/rivetkit/context.py` `ActorContext.keep_awake`) | PARITY | | `tests/engine/test_gateway_keep_awake.py::test_keep_awake_holds_off_sleep_until_its_task_ends` |
| `c.waitUntil(promise)` (`ts/actor/config.ts:469`) | `ctx.wait_until(awaitable)` (`python/rivetkit/context.py` `ActorContext.wait_until`) | PARITY | | `tests/engine/test_gateway_keep_awake.py::test_wait_until_does_not_hold_off_sleep_and_runs_until_its_write_at_shutdown` |
| `c.sleep()` (`ts/actor/config.ts:472`) | `ctx.sleep()` (`python/rivetkit/context.py` `ActorContext.sleep`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_ctx_sleep_runs_on_sleep_and_the_next_call_wakes_the_actor` |
| `c.destroy()` (`ts/actor/config.ts:473`) | `ctx.destroy()` (`python/rivetkit/context.py` `ActorContext.destroy`) | PARITY | | `tests/engine/test_gateway_lifecycle.py::test_ctx_destroy_runs_on_destroy_then_get_or_create_makes_a_new_empty_actor` |
| `c.client()` (`ts/actor/config.ts:474`) | `ctx.client()` (`python/rivetkit/context.py` `ActorContext.client`) | PARITY | | `tests/engine/test_gateway_client_in_actors.py::test_an_actor_calls_another_and_returns_its_output` |
| `c.state`, `c.kv`, `c.queue`, `c.saveState()`, `c.preventSleep`, `c.setPreventSleep()` (`ts/actor/config.ts:420`) | none | EXCLUDED | Deprecated in Rivet 3. | |
| `c.run`, the workflow context (`ts/actor/config.ts:430`) | none | EXCLUDED | Workflows are out of scope. | |

## The client

### Configuration

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `createClient(endpoint or config)` (`ts/client/mod.ts:66`) | `Client(endpoint=None, *, ...)`, with `async with` (`python/rivetkit/client/_client.py` `Client.__init__`) | DIVERGENCE | The client is a class whose keyword arguments are the config fields, and leaving `async with` closes it. | `tests/test_client.py::test_leaving_async_with_closes_the_client` |
| Endpoint from `RIVET_ENGINE`, then `RIVET_ENDPOINT`, then `http://localhost:6420` with a warning (`ts/client/config.ts:36`) | The same (`python/rivetkit/client/_settings.py` `resolve`) | PARITY | | `tests/test_client.py::test_no_endpoint_anywhere_warns_and_uses_the_local_engine` |
| Namespace and token in the endpoint URL (`ts/utils/endpoint-parser.ts:38`) | The same | PARITY | | `tests/test_client.py::test_credentials_in_the_endpoint_go_in_headers_not_in_the_url` |
| `token`, then `RIVET_TOKEN`, then `default` for a local engine (`ts/client/config.ts:54`) | The same | PARITY | | `tests/test_client.py::test_an_engine_on_this_machine_gets_the_default_token_and_namespace` |
| `namespace` and `poolName`, then `RIVET_NAMESPACE` and `RIVET_POOL` (`ts/client/config.ts:63`) | `namespace`, `pool_name`, then the same variables | PARITY | | `tests/test_client.py::test_the_environment_fills_a_missing_token_namespace_and_pool` |
| `headers` on every request, which win over a request's own except its trace headers (`ts/engine-client/actor-http-client.ts:88`) | The same | PARITY | | `tests/test_client.py::test_client_headers_win_except_for_a_requests_trace_context_and_ray_id` |
| `getToken`, which caches a JWT until it expires and renews a refused token (`ts/client/token-provider.ts:24`) | `token` as a function that takes `force_refresh` | PARITY | | `tests/test_client_auth.py::test_a_jwt_is_used_until_5_seconds_before_it_expires` |
| `retryBudget` (`ts/client/retry-budget.ts:19`) | `retry_budget=RetryBudget(...)` (`python/rivetkit/client/_retry.py` `RetryBudget`) | PARITY | | `tests/test_client.py::test_a_spent_retry_budget_raises_the_refusal_at_once` |
| `disableMetadataLookup` (`ts/client/config.ts:106`) | `disable_metadata_lookup` | PARITY | | `tests/test_client.py::test_a_disabled_metadata_lookup_sends_none` |
| `maxInputSize` (`ts/client/config.ts:113`) | `max_input_size` | PARITY | | `tests/test_client.py::test_an_input_larger_than_max_input_size_raises_value_error` |
| `gateway.skipReadyWait`, and the same option on a call (`ts/client/config.ts:78`) | `Client(skip_ready_wait=...)`, and `skip_ready_wait` on `action`, `fetch`, `stream`, `websocket` and `connect` (`python/rivetkit/client/_query.py` `gateway_target`) | DIVERGENCE | Both send `rvt-skip-ready-wait`, `x-rivet-skip-ready-wait` and `rivet_skip_ready_wait` in the same places, but a `fetch`, WebSocket or connection by ID that skips stays on `/gateway/{id}`, where TypeScript sends it to `/` with `x-rivet-target` (`ts/engine-client/mod.ts:593`). Engine 3.1.4 routes both the same, and it accepts the flag without acting on it (`engine/pegboard-gateway/src/routes.rs:49`). | `tests/test_client.py::test_skip_ready_wait_reaches_the_gateway_on_every_kind_of_call`, `tests/engine/test_gateway_client_raw.py::test_every_kind_of_call_that_skips_the_ready_wait_reaches_the_actor` |
| `fetch`, to replace the HTTP client (`ts/client/config.ts:103`) | none | DIVERGENCE | `httpx` takes proxy and TLS settings from the environment, so the client keeps its transport private. | `python/rivetkit/client/_transport.py` `NetworkTransport` |
| The SDK's `User-Agent` header (`ts/client/utils.ts:158`) | `httpx`'s `User-Agent` | DIVERGENCE | The client sends the default header of its HTTP library. | `python/rivetkit/client/_transport.py` `NetworkTransport` |
| The metadata lookup, which can name another endpoint, namespace and token (`ts/engine-client/mod.ts:96`) | The same | PARITY | | `tests/test_client.py::test_the_metadata_lookup_redirects_later_requests` |
| The lookup starts when the client is made, asks until the engine answers, and is shared per endpoint (`ts/engine-client/metadata.ts:12`) | It starts at the first call, asks until the engine answers, and belongs to one client | DIVERGENCE | A client makes no request before its first call. | `tests/test_client.py::test_a_failed_metadata_lookup_is_retried_until_the_engine_answers` |
| The lookup's namespace and token count only with its endpoint (`ts/engine-client/mod.ts:103`) | Each field counts on its own (`python/rivetkit/client/_settings.py` `Settings.with_metadata`) | DIVERGENCE | Python follows the Rust client here. The SDKs differ only when the answer names a namespace or a token without an endpoint. | `python/rivetkit/client/_settings.py` `Settings.with_metadata` |
| `client.dispose()` (`ts/client/client.ts:546`) | `await client.close()` (`python/rivetkit/client/_client.py` `Client.close`) | DIVERGENCE | A call on a closed client raises `ActorClientError`, where TypeScript keeps stateless calls working after `dispose`. | `tests/test_client.py::test_close_releases_the_transport_and_later_calls_raise` |
| `client.auth.issueToken({ subject, grants, expiresIn })` (`ts/client/client.ts:235`) | `await client.issue_token(grants, *, subject, expires_in)` (`python/rivetkit/client/_client.py` `Client.issue_token`) | PARITY | | `tests/engine/test_gateway_client.py::test_the_client_issues_a_namespace_token` |
| Types inferred from the registry, such as `client.counter.getOrCreate()` (`ts/client/client.ts:584`) | `client.get_or_create("counter", ...)`, untyped | EXCLUDED | Python's type checkers cannot derive the client's types from a registry object, as TypeScript's can, so the client takes the actor's name as a string. | |
| `devtools` (`ts/client/config.ts:120`) | none | EXCLUDED | Browser only. | |
| `getUpgradeWebSocket` (`ts/client/config.ts:89`) | none | EXCLUDED | JavaScript host only. | |

### Handles

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `get(key, { params })` (`ts/client/client.ts:313`) | `client.get(name, key=(), *, params=None)` (`python/rivetkit/client/_client.py` `Client.get`) | PARITY | | `tests/engine/test_gateway_client.py::test_get_of_a_missing_actor_raises_not_found` |
| A key is a string or an array, and `[]` without one (`ts/client/client.ts:319`) | The same | PARITY | | `tests/test_client.py::test_a_handle_without_a_key_names_the_actor_of_the_empty_key` |
| `getOrCreate(key, { createWithInput, createInRegion, poolName })` (`ts/client/client.ts:353`) | `client.get_or_create(...)` (`python/rivetkit/client/_client.py` `Client.get_or_create`) | PARITY | | `tests/test_client.py::test_region_and_pool_reach_the_actor_a_call_creates` |
| `getForId(actorId)` (`ts/client/client.ts:276`) | `client.get_for_id(name, actor_id)` (`python/rivetkit/client/_client.py` `Client.get_for_id`) | PARITY | | `tests/engine/test_gateway_client.py::test_create_then_get_for_id_reaches_the_same_actor` |
| `create(key, { input, region, poolName, params })` (`ts/client/client.ts:398`) | `await client.create(...)` (`python/rivetkit/client/_client.py` `Client.create`) | DIVERGENCE | Python sends an input such as `0` or `""`, which TypeScript drops because it is falsy (`ts/engine-client/mod.ts:331`). | `tests/test_client.py::test_create_then_get_for_id_reaches_the_same_actor` |
| `getParams`, called for each connection attempt and WebSocket (`ts/client/actor-handle.ts:136`) | `params` as a function, plain or coroutine | DIVERGENCE | Python also calls it for each action and `fetch`, so every call carries fresh params. | `tests/test_client_auth.py::test_a_params_function_is_called_for_each_call_and_each_attempt` |
| A handle's `signal` (`ts/client/client.ts:128`) | `asyncio` cancellation | DIVERGENCE | Cancelling the awaiting task stops the call. | `tests/test_client_connection.py::test_a_cancelled_action_that_was_never_sent_never_reaches_the_actor` |
| Keys in the gateway's `rvt-key` form and the control plane's slash form (`ts/actor/keys.ts:65`) | The same | PARITY | | `tests/test_client.py::test_gateway_key_is_the_canonical_form` |
| The token in the gateway URL (`ts/engine-client/actor-websocket-client.ts:291`) | The token in a header or a subprotocol | DIVERGENCE | Python keeps the token out of URLs, so logs of URLs never hold it. The gateway routes both the same. | `tests/test_client.py::test_credentials_in_the_endpoint_go_in_headers_not_in_the_url` |
| Requests to an actor by ID name the namespace (`ts/engine-client/actor-websocket-client.ts:203`) | The same | PARITY | | `tests/test_client_raw.py::test_every_call_by_id_reaches_the_actor_in_the_clients_namespace` |
| `resolve()`, which finds a key that another datacenter holds (`ts/client/actor-handle.ts:1050`) | `await handle.resolve()` (`python/rivetkit/client/_client.py` `ActorHandle.resolve`) | PARITY | | `tests/test_client.py::test_resolve_finds_an_actor_whose_key_another_datacenter_holds` |
| A refused `create`, `getOrCreate` resolve or `fork` is sent again after Rivet's hint (`ts/client/resolve-gateway-target.ts:20`) | The same | PARITY | | `tests/test_client.py::test_a_refused_create_with_a_hint_is_sent_again` |
| `handle.increment(5)` calls an action (`ts/client/client.ts:669`) | The same (`python/rivetkit/client/_sugar.py` `ActionAttributes`) | PARITY | | `tests/test_client.py::test_a_name_starting_with_an_underscore_is_not_an_action` |
| `handle.action({ name, args, signal })` (`ts/client/actor-handle.ts:309`) | `await handle.action(name, *args)` (`python/rivetkit/client/_client.py` `ActorHandle.action`) | DIVERGENCE | The arguments are positional, and `asyncio` cancellation replaces the signal. | `tests/test_client.py::test_an_action_name_is_one_path_segment` |
| `handle.users.add("Ada")` calls `users.add` (`ts/client/client.ts:672`) | `handle.action("users.add", "Ada")` | EXCLUDED | An attribute call covers a name of one part, and `handle.action` takes any name, dotted names included. | |
| An action over HTTP, with params in `x-rivet-conn-params` (`ts/client/actor-handle.ts:398`) | The same | PARITY | | `tests/test_client.py::test_params_reach_the_actor` |
| An action is sent up to 5 times while its actor restarts or the gateway refuses it (`ts/client/lifecycle-errors.ts:57`) | The same (`python/rivetkit/client/_retry.py` `retrying`) | PARITY | | `tests/test_client.py::test_an_action_is_sent_again_while_its_actor_restarts` |
| A call by key is sent again while its actor is starting, stopping or gone (`ts/client/actor-handle.ts:361`) | The same | PARITY | | `tests/test_client.py::test_get_of_a_missing_actor_is_sent_24_times_before_it_raises` |
| A call that meets a token refusal renews the token, and a read is sent again (`ts/engine-client/mod.ts:131`) | The same | PARITY | | `tests/test_client_auth.py::test_a_refused_read_is_sent_again_with_a_new_token` |
| An action named `destroy` waits until the actor is gone (`ts/client/actor-handle.ts:449`) | The same wait: up to 1 s, a lookup every 25 ms, and a failed lookup raises (`python/rivetkit/client/_client.py` `ActorHandle._destroy`) | DIVERGENCE | Python looks a handle by key up by its key, because it sends calls by key without first resolving the ID, so it also waits after a call that skips the ready wait, where TypeScript has no ID and does not wait. | `tests/test_client.py::test_an_action_named_destroy_returns_once_the_engine_no_longer_lists_the_actor`, `tests/engine/test_gateway_client.py::test_an_action_named_destroy_returns_once_the_actor_is_gone` |
| A stateless call whose actor failed to start reports why, from the actor's record (`ts/client/actor-query.ts:64`) | The same, in code the connection shares (`python/rivetkit/client/_client.py` `Client._with_start_failure`) | DIVERGENCE | Python also reports why for a handle by ID and on the last send, as its connection does, where TypeScript looks only between the sends of a handle by key (`ts/client/actor-handle.ts:626`). Engine 3.1.4 never sends the two errors that trigger the lookup, so only the fake engine proves it. | `tests/test_client.py::test_an_action_whose_actor_failed_to_start_reports_why_from_its_record`, `tests/test_client.py::test_a_fetch_whose_actor_failed_to_start_raises_why_from_its_record` |
| `fetch(input, init)` (`ts/client/actor-handle.ts:752`) | `await handle.fetch(path, *, method, headers, body)` (`python/rivetkit/client/_client.py` `ActorHandle.fetch`) | DIVERGENCE | Python takes a path and keyword arguments, since it has no standard `Request` type. | `tests/test_client_raw.py::test_fetch_sends_the_method_headers_body_and_params_and_returns_the_response` |
| A `fetch` response body streams (`ts/client/raw-utils.ts:34`) | `async with handle.stream(...)` (`python/rivetkit/client/_client.py` `ActorHandle.stream`) | DIVERGENCE | `fetch` reads the whole body, and `stream` yields it as it arrives. | `tests/test_client_raw.py::test_stream_yields_the_body_as_the_actor_sends_it_and_releases_it` |
| `webSocket(path, protocols)` (`ts/client/actor-handle.ts:1022`) | `await handle.websocket(path, *, protocols)` (`python/rivetkit/client/_client.py` `ActorHandle.websocket`) | DIVERGENCE | Python sends the caller's protocols after Rivet's own, where TypeScript 3.1.4 drops them (`ts/client/raw-utils.ts:160`). | `tests/test_client_raw.py::test_websocket_dials_the_path_with_rivets_subprotocols_then_the_callers` |
| `getGatewayUrl()` (`ts/client/actor-handle.ts:1091`) | `await handle.gateway_url()` (`python/rivetkit/client/_client.py` `ActorHandle.gateway_url`) | PARITY | | `tests/test_client_raw.py::test_gateway_url_by_key_carries_the_routing_and_the_token` |
| `handle.issueToken({ permissions, subject, expiresIn })` (`ts/client/actor-handle.ts:1066`) | `await handle.issue_token(...)` (`python/rivetkit/client/_client.py` `ActorHandle.issue_token`) | PARITY | | `tests/engine/test_gateway_client.py::test_an_issued_actor_token_reaches_that_actor_by_id_and_no_other` |
| The control plane's `Authorization: Bearer` header (`ts/engine-client/api-utils.ts:36`) | `x-rivet-token` (`python/rivetkit/client/_client.py` `Client._send`) | DIVERGENCE | The engine accepts both headers, and Python sends one header for every request. | `python/rivetkit/client/_client.py` `Client._send` |
| `reload()` (`ts/client/actor-handle.ts:1098`) | none | EXCLUDED | It serves dynamic actors, which are out of scope. | |
| `handle.send(queue, body)` (`ts/client/actor-handle.ts:144`) | none | EXCLUDED | Deprecated in Rivet 3. | |

### Connections

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `connect()` returns at once and opens in the background (`ts/client/client.ts:529`) | `handle.connect()` (`python/rivetkit/client/_client.py` `ActorHandle.connect`) | PARITY | | `tests/test_client_connection.py::test_an_action_waits_while_the_connection_opens` |
| `connect(params)` (`ts/client/actor-handle.ts:720`) | `handle.connect(params=...)` | PARITY | | `tests/test_client_auth.py::test_connect_params_replace_the_handles` |
| An action over the connection (`ts/client/actor-conn.ts:363`) | `await conn.action(name, *args)` (`python/rivetkit/client/_connection.py` `ActorConnection.action`) | PARITY | | `tests/test_client_connection.py::test_concurrent_actions_each_get_their_own_answer` |
| An action's `signal`, which drops it before it is sent (`ts/client/actor-conn.ts:419`) | `asyncio` cancellation | DIVERGENCE | Cancelling the awaiting task drops an action not yet sent. | `tests/test_client_connection.py::test_a_cancelled_action_that_was_never_sent_never_reaches_the_actor` |
| `on(event, callback)` and `once(event, callback)` (`ts/client/actor-conn.ts:1244`) | `conn.on`, `conn.once` (`python/rivetkit/client/_connection.py` `ActorConnection.on`) | PARITY | | `tests/test_client_connection.py::test_on_receives_events_with_their_arguments_until_turned_off` |
| Subscriptions are sent again on each new connection (`ts/client/actor-conn.ts:838`) | The same | PARITY | | `tests/test_client_connection.py::test_a_dropped_connection_reopens_and_its_subscriptions_still_deliver` |
| `onOpen`, `onClose`, `onError`, `onStatusChange` (`ts/client/actor-conn.ts:1313`) | `on_open`, `on_close`, `on_error`, `on_status_change` (`python/rivetkit/client/_connection.py` `ActorConnection.on_open`) | PARITY | | `tests/test_client_connection.py::test_the_lifecycle_callbacks_follow_the_connection` |
| `onOpen` registered on an open connection fires soon after (`ts/client/actor-conn.ts:1356`) | The same | PARITY | | `tests/test_client_connection.py::test_on_open_registered_while_open_fires_once_soon_after` |
| `connStatus`, `idle` once stopped or disposed (`ts/client/actor-conn.ts:87`) | `conn.status`, a `ConnectionStatus` (`python/rivetkit/client/_connection.py` `ActorConnection.status`) | PARITY | | `tests/test_client_connection.py::test_close_closes_the_socket_fails_pending_actions_and_stops` |
| `ready`, a promise of the first open (`ts/client/actor-conn.ts:1344`) | `await conn.wait_open()` (`python/rivetkit/client/_connection.py` `ActorConnection.wait_open`) | DIVERGENCE | A coroutine that also raises the error that stopped the connection, so a caller never waits for an open that cannot come. | `tests/test_client_connection.py::test_wait_open_raises_once_the_connection_is_closed` |
| `actorId`, `connId` (`ts/client/actor-conn.ts:1652`) | `conn.actor_id`, `conn.connection_id` (`python/rivetkit/client/_connection.py` `ActorConnection.actor_id`) | PARITY | | `tests/test_client_connection.py::test_the_connection_names_its_actor_and_its_id_from_the_init` |
| `dispose()` (`ts/client/actor-conn.ts:1678`) | `await conn.close()` (`python/rivetkit/client/_connection.py` `ActorConnection.close`) | DIVERGENCE | One name, `close`, for the client, the connection and the WebSocket. | `tests/test_client_connection.py::test_close_closes_the_socket_fails_pending_actions_and_stops` |
| Reconnect after 0.25 s doubling to 30 s, and at least Rivet's `retry_after_ms` (`ts/client/actor-conn.ts:507`) | The same | PARITY | | `tests/test_client_connection.py::test_a_refused_open_waits_the_hint_it_carries` |
| An attempt with no `Init` in 20 s is made again (`ts/client/actor-conn.ts:608`) | The same | PARITY | | `tests/test_client_connection.py::test_an_attempt_that_gets_no_init_in_time_is_retried_and_keeps_its_actions` |
| The connection stops for good when the actor is destroyed, the token is refused, or the open fails for a reason the next attempt meets again (`ts/client/actor-conn.ts:571`) | The same | PARITY | | `tests/test_client_connection.py::test_a_refusal_from_on_before_connect_stops_the_connection_for_good` |
| `actor.not_found` stops a connection by ID or by `get`, not by `getOrCreate` (`ts/client/actor-conn.ts:303`) | The same | PARITY | | `tests/test_client_connection.py::test_not_found_stops_a_connection_by_id_or_get_but_not_get_or_create` |
| A connection refused for its token renews it and tries once more (`ts/client/actor-conn.ts:663`) | The same | PARITY | | `tests/test_client_auth.py::test_a_connection_refused_for_its_token_opens_with_a_new_one` |
| A failed attempt fails the queued actions (`ts/client/actor-conn.ts:1156`) | The same | PARITY | | `tests/test_client_connection.py::test_an_action_queued_while_an_attempt_fails_fails_with_that_error` |
| Sent actions fail when the socket drops (`ts/client/actor-conn.ts:1133`) | The same | PARITY | | `tests/test_client_connection.py::test_an_action_sent_before_the_connection_drops_fails` |
| An `Error` for the whole connection fails the pending actions (`ts/client/actor-conn.ts:921`) | The same | PARITY | | `tests/test_client_connection.py::test_an_error_the_actor_sends_for_the_connection_fails_its_actions` |
| A connection whose actor failed to start reports why (`ts/client/actor-conn.ts:944`) | The same | PARITY | | `tests/test_client_connection.py::test_an_actor_that_failed_to_start_reports_why` |
| A callback that throws is logged and the connection goes on (`ts/client/actor-conn.ts:1232`) | The same | PARITY | | `tests/test_client_connection.py::test_a_callback_that_raises_is_logged_and_the_connection_goes_on` |
| `isConnected` (`ts/client/actor-conn.ts:1337`) | none | EXCLUDED | Deprecated in TypeScript 3.1.4. Read `conn.status`. | |
| Node keep-alive timer (`ts/client/actor-conn.ts:203`) | none | EXCLUDED | Node only. | |
| `conn.send(queue, body)` (`ts/client/actor-conn.ts:321`) | none | EXCLUDED | Deprecated in Rivet 3. | |

### Client errors

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `ActorError` with `group`, `code`, `message` and `metadata` (`ts/actor/errors.ts:142`) | `RivetError` | PARITY | | `tests/engine/test_gateway_client.py::test_a_non_public_error_arrives_as_rivet_error_without_its_text` |
| `rayId`, `statusCode` and `actor` on a received error (`ts/client/utils.ts:199`) | `ray_id`, `status_code`, `actor` (`python/rivetkit/errors.py` `RivetError.__init__`) | PARITY | | `tests/test_client.py::test_an_error_carries_its_status_ray_id_and_actor` |
| An error of group `user` arrives as `ActorError` (`ts/client/utils.ts:253`) | It arrives as `UserError`, a `RivetError` | DIVERGENCE | `except UserError` catches it on the client as in the actor, and `except RivetError` still does too. | `tests/test_client.py::test_a_user_error_arrives_as_user_error_with_its_fields` |
| `ActorClientError`, `HttpRequestError`, `ActorConnDisposed` (`ts/client/errors.ts:9`) | The same (`python/rivetkit/errors.py` `ActorClientError`) | PARITY | | `tests/test_client.py::test_the_client_module_exports_every_error_a_caller_catches` |
| An answer the client cannot read raises `HttpRequestError` (`ts/client/utils.ts:264`) | The same | PARITY | | `tests/test_client.py::test_an_unreadable_answer_raises_http_request_error` |
| No answer raises `HttpRequestError` with the cause (`ts/client/utils.ts:185`) | The same | PARITY | | `tests/test_client_network.py::test_no_answer_raises_http_request_error_with_the_network_error_as_cause` |
| `ManagerError`, `MalformedResponseMessage` (`ts/client/errors.ts:11`) | none | EXCLUDED | TypeScript exports them and never raises them. | |

## The registry and process lifecycle

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `setup({ use })` (`ts/registry/index.ts:1317`) | `Registry()` and `register(name, cls, options)` (`python/rivetkit/registry.py` `Registry.register`) | DIVERGENCE | Each actor class is registered on its own call, which checks it at once. | `tests/test_registry.py::test_register_rejects_a_duplicate_actor_name` |
| `registry.start()` (`ts/registry/index.ts:1104`) | `registry.start()` (`python/rivetkit/registry.py` `Registry.start`) | DIVERGENCE | Python blocks until shutdown, as the Rust SDK does, where TypeScript returns at once and Node's open handles keep the process alive. | `tests/test_logging.py::test_start_sets_up_logging_then_serves_then_flushes_trace_export` |
| `registry.startEnvoy()` (`ts/registry/index.ts:993`) | `await registry.serve()` (`python/rivetkit/registry.py` `Registry.serve`) | DIVERGENCE | Python's `serve()` is the node mode coroutine. TypeScript's `serve()` is the serverless handler, which 3.1.4 disables. | `tests/engine/test_testing_serve.py::test_serve_runs_the_registry_for_the_block` |
| `registry.shutdown()`, which waits for the drain (`ts/registry/index.ts:867`) | `registry.shutdown()`, after which `serve()` returns once drained (`python/rivetkit/registry.py` `Registry.shutdown`) | DIVERGENCE | `shutdown()` is synchronous, and the caller awaits `serve()` for the drain. | `tests/test_registry.py::test_health_of_a_registry_told_to_shut_down_is_shutting_down` |
| A second `start()` or `startEnvoy()` shares the first start (`ts/registry/index.ts:716`) | A second `serve()` raises `RuntimeError` (`python/rivetkit/registry.py` `Registry.serve`) | DIVERGENCE | Serving takes core's registry for good, so a registry serves once. Make a new `Registry` to serve again. | `tests/test_shutdown.py::test_a_second_serve_raises_before_it_reaches_core` |
| SIGINT and SIGTERM start a graceful drain (`ts/registry/index.ts:803`) | `registry.start()` (`python/rivetkit/registry.py` `Registry.start`) | PARITY | | `tests/test_shutdown.py::test_start_drains_then_ends_the_process_with_the_signal` |
| `shutdown.disableSignalHandlers` (`ts/registry/config/index.ts:351`) | Call `await registry.serve()` in place of `start()` | DIVERGENCE | `serve()` installs no signal handler. | `python/rivetkit/registry.py` `Registry.serve` |
| `registry.startAndWait()`, which starts and waits until the engine routes to the registry (`ts/registry/index.ts:1007`) | `await registry.wait_ready()` beside a running `serve()` (`python/rivetkit/registry.py` `Registry.wait_ready`) | DIVERGENCE | `serve()` runs until shutdown, so the wait is a call of its own. It raises `RuntimeError` when serving ends before the registry joined the engine. | `tests/engine/test_registry_settings.py::test_wait_ready_then_the_count_follows_the_actors`, `tests/test_registry.py::test_wait_ready_raises_when_serving_ends_before_the_registry_joined` |
| Connection settings in code: `endpoint`, `token`, `namespace`, `node.poolName`, `node.version`, `startEngine`, `engineHost`, `enginePort` and `startServices` (`ts/registry/config/index.ts:215`) | `Registry(endpoint=..., token=..., namespace=..., pool_name=..., version=..., start_engine=..., engine_host=..., engine_port=..., start_services=...)` (`python/rivetkit/registry.py` `Registry`) | PARITY | | `tests/test_serve_config.py::test_settings_in_code_win_over_the_environment` |
| A setting left out falls back to its variable: `RIVET_ENGINE`, then `RIVET_ENDPOINT`, and `RIVET_TOKEN`, `RIVET_NAMESPACE`, `RIVET_POOL`, `RIVET_NODE_VERSION`, `RIVET_RUN_ENGINE_HOST` and `RIVET_RUN_ENGINE_PORT` (`ts/utils/env-vars.ts:9`) | The same, in the same order (`python/rivetkit/_serve_config.py` `ServeSettings.resolve`) | PARITY | | `tests/test_serve_config.py::test_the_environment_fills_what_code_leaves_out`, `tests/test_serve_config.py::test_rivet_engine_comes_before_rivet_endpoint` |
| `RIVET_RUN_ENGINE=1`, which an endpoint conflicts with (`ts/registry/config/index.ts:393`) | The same | PARITY | | `tests/test_serve_config.py::test_start_engine_starts_one_at_its_host_and_port`, `tests/test_serve_config.py::test_invalid_or_conflicting_settings_raise_value_error` |
| `RIVET_RUN_SERVICES`, and Rivet's Services by default with a managed local engine (`ts/registry/config/index.ts:419`) | `RIVET_RUN_SERVICES` and `start_services` the same, but the default needs `RIVET_SERVICES_BINARY` (`python/rivetkit/_serve_config.py` `ServeSettings.resolve`) | DIVERGENCE | TypeScript's npm package ships the Services binary, and no Python package ships it, so the default applies only when `RIVET_SERVICES_BINARY` names one. | `tests/test_serve_config.py::test_services_start_with_a_managed_local_engine_by_default` |
| `RIVETKIT_RUNTIME_MODE`, which refuses `serverless` (`ts/utils/env-vars.ts:62`) | The same | PARITY | | `tests/test_serve_config.py::test_the_node_runtime_modes_serve`, `tests/test_serve_config.py::test_invalid_or_conflicting_settings_raise_value_error` |
| `NODE_ENV=production` without an endpoint fails with `endpoint_not_configured` (`ts/registry/native.ts:5870`) | The same, as the `RivetError` `native.endpoint_not_configured` | PARITY | | `tests/test_serve_config.py::test_serve_in_production_without_an_endpoint_raises_before_serving` |
| An error log in production when the node version defaulted (`ts/registry/index.ts:737`) | The same | PARITY | | `tests/test_serve_config.py::test_serve_logs_an_error_when_the_version_defaulted_in_production` |
| `maxIncomingMessageSize`, `maxOutgoingMessageSize`, 64 KiB and 1 MiB by default (`ts/registry/config/index.ts:126`) | `Registry(max_incoming_message_size=..., max_outgoing_message_size=...)` with the same defaults (`python/rivetkit/registry.py` `Registry`) | PARITY | | `tests/engine/test_registry_settings.py::test_the_default_message_sizes_refuse_larger_messages`, `tests/engine/test_registry_settings.py::test_raised_message_sizes_let_larger_messages_through` |
| `shutdown.gracePeriodMs` bounds the drain, else the engine's shutdown budget, else 30 s, and 4 s after a signal to a development host with a local engine (`ts/registry/index.ts:880`) | `Registry(shutdown_grace_period=...)`, in seconds, with the same defaults (`python/rivetkit/registry.py` `Registry`) | PARITY | | `tests/test_shutdown.py::test_shutdown_grace_period_wins_over_the_engine_budget`, `tests/test_shutdown.py::test_a_signal_to_a_development_host_with_a_local_engine_waits_four_seconds` |
| A second signal, or a signal after `shutdown()` began, ends the process at once (`ts/registry/index.ts:826`) | The same | PARITY | | `tests/test_shutdown.py::test_a_second_signal_ends_the_process_at_once`, `tests/test_shutdown.py::test_a_signal_after_shutdown_began_ends_the_process_at_once` |
| After the drain, the process ends with the signal, so its exit status is 130 or 143, and as PID 1 it exits with that status (`ts/registry/index.ts:62`) | The same | PARITY | | `tests/test_shutdown.py::test_start_drains_then_ends_the_process_with_the_signal`, `tests/test_shutdown.py::test_as_pid_1_start_exits_with_128_plus_the_signal` |
| Cancelling the serving task still drains the actors (`ts/registry/index.ts:867`) | Cancelling `await registry.serve()` shuts down and drains them, and logs a failure of serving it can no longer raise (`python/rivetkit/registry.py` `Registry._serve`) | PARITY | | `tests/test_shutdown.py::test_cancelling_serve_logs_how_serving_failed_meanwhile`, `tests/engine/test_registry_shutdown.py::test_cancelling_the_serve_task_lets_the_actors_sleep_first` |
| `registry.activeActorCount()`, `onActiveActorCountChange()` (`ts/registry/index.ts:1132`) | `registry.active_actor_count()`, `registry.on_active_actor_count_change(callback)` (`python/rivetkit/registry.py` `Registry.on_active_actor_count_change`) | PARITY | | `tests/engine/test_registry_settings.py::test_wait_ready_then_the_count_follows_the_actors`, `tests/test_registry.py::test_count_callbacks_get_each_count_until_removed` |
| `registry.routes.health()` (`ts/registry/index.ts:595`) | `registry.health()` (`python/rivetkit/registry.py` `Registry.health`) | PARITY | | `tests/engine/test_gateway_operations.py::test_health_is_200_and_ok_once_the_engine_pings_the_host` |
| `setupTest(c, registry)` (`ts/test/mod.ts:11`) | `async with rivetkit.testing.serve(registry) as client` (`python/rivetkit/testing.py` `serve`) | DIVERGENCE | The helper is an async context manager that yields a client and shuts the registry down when the block ends. | `tests/engine/test_testing_serve.py::test_serve_runs_the_registry_for_the_block` |
| A test registry serves where the registry's config points (`ts/test/mod.ts:18`) | It always starts or reuses a local engine, and each block joins a pool of its own (`python/rivetkit/testing.py` `serve`) | DIVERGENCE | A shell with production variables never sends a test registry to production, and registries served at once never route to each other, as with the test helper of Rivet's Rust SDK. | `tests/engine/test_testing_serve.py::test_serve_uses_a_local_engine_whatever_the_endpoint_variables_say`, `tests/engine/test_testing_serve.py::test_registries_served_at_once_each_get_their_own_actors` |
| Test mode sets `_RIVET_TEST_INSPECTOR_TOKEN` to `token` unless it is set (`ts/registry/native.ts:5957`) | The same | PARITY | | `tests/test_testing.py::test_serve_sets_the_inspector_test_token_unless_it_is_set`, `tests/engine/test_testing_serve.py::test_the_inspector_accepts_the_test_token` |
| The inspector's HTTP API (`ts/registry/native.ts:4318`) | Core serves it | PARITY | | `tests/engine/test_gateway_appearance.py::test_the_inspector_lists_the_action_names` |
| Each actor serves the inspector's web page at `/inspector/ui/` and the stylesheet of custom tabs at `/inspector/tab.css` (`core/inspector_bundle/mod.rs:3`) | Both answer 404 with `inspector.ui_asset_not_found`; the inspector's HTTP API works | NOT DONE | rivetkit-core 3.1.4 on crates.io ships without the files its build embeds, although the crate's `inspector-dist/README.md` says publishing stages them, and the page's source is not in Rivet's public repository. The darwin-arm64 binary of `@rivetkit/rivetkit-napi` 3.1.4 holds no HTML page either. Serving them needs a core release that ships them. | |
| The inspector runs an action without the connection hooks (`ts/registry/native.ts:4697`) | Core's inspector runs them, with empty params (`core/registry/inspector.rs:329`) | DIVERGENCE | TypeScript answers the inspector with its own routes (`ts/registry/native.ts:5882`), and this SDK leaves the inspector to core, as Rivet's Rust SDK does, so it keeps up with Rivet's dashboard without a copy of those routes, and an actor whose `on_before_connect` requires params refuses the dashboard's run action with HTTP 500. | `tests/engine/test_gateway_appearance.py::test_the_inspector_runs_an_action_through_the_connection_hooks_with_no_params` |
| `inspector.tabs` (`ts/actor/config.ts:1421`) | `ActorOptions(inspector_tabs=[InspectorTab(...)], hidden_inspector_tabs=...)` (`python/rivetkit/actor.py` `ActorOptions.inspector_tabs`) | DIVERGENCE | Two options, the actor's own tabs and the built-in tabs to hide, in place of one list whose entries carry `hidden`. | `tests/engine/test_gateway_appearance.py::test_the_inspector_serves_the_files_of_the_actors_own_tab` |
| `registry.listen()` (`ts/registry/index.ts:503`) | none | EXCLUDED | It serves TypeScript's own HTTP routes. A Python host serves `registry.health()` and `registry.prometheus_metrics()` from its own web framework, as [`examples/health.py`](../examples/health.py) does with the standard library. | |
| `registry.handler()`, `registry.serve()`, `routes.metadata()` (`ts/registry/index.ts:278`) | none | EXCLUDED | TypeScript 3.1.4 disables serverless, so these throw. | |
| Worker threads (`ts/registry/config/index.ts:63`) | none | EXCLUDED | Node only. | |
| The welcome banner and `noWelcome` (`ts/registry/index.ts:1243`) | No banner | DIVERGENCE | Python prints nothing at start. | `python/rivetkit/registry.py` `Registry.start` |

## Logging, metrics and tracing

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| `c.log` adds `actorId`, `actorName` and `actorKey` (`ts/registry/native.ts:3115`) | `ctx.log`, a `logging.LoggerAdapter` that adds `actor`, `key` and `actor_id` (`python/rivetkit/_logging.py` `ActorLog`) | DIVERGENCE | The attributes have Python's names, and the adapter fits the standard `logging` module. | `tests/test_logging.py::test_ctx_log_adds_the_actor_name_key_and_id_to_each_record` |
| In an action or a plain request, `c.log` adds `rayId`, and `traceId` and `spanId` while tracing records the call (`ts/registry/native.ts:3115`) | `ctx.log` adds `ray_id`, `trace_id` and `span_id` the same way (`python/rivetkit/_logging.py` `ActorLog`) | PARITY | | `tests/engine/test_gateway_tracing.py::test_a_log_record_of_an_action_carries_its_ray_trace_and_span_ids`, `tests/test_tracing.py::test_actions_that_run_at_once_each_log_their_own_ids` |
| SDK log lines in logfmt (`ts/common/log.ts:67`) | The same (`python/rivetkit/_logging.py` `LogfmtFormatter`) | PARITY | | `tests/test_logging.py::test_configure_writes_logfmt_lines_to_stderr_at_warn_once` |
| `logging.baseLogger` (`ts/registry/config/index.ts:192`) | Any `logging` setup, which `start()` leaves alone | DIVERGENCE | Python's `logging` module is the place to plug in another logger. | `tests/test_logging.py::test_configure_does_nothing_when_the_root_logger_has_a_handler` |
| `RIVET_LOG_LEVEL`, then `LOG_LEVEL`, set the level of the SDK's lines (`ts/utils/env-vars.ts:98`) | The same | PARITY | | `tests/test_logging.py::test_configure_sets_the_level_of_rivet_log_level`, `tests/test_logging.py::test_configure_falls_back_from_rivet_log_level_to_log_level` |
| An unknown word in those variables logs at `info` (`ts/common/log.ts:49`) | It logs at `warn`, with a warning that names the variable and the word | DIVERGENCE | `warn` is the default level, so a typo leaves the level where it was and says so. | `tests/test_logging.py::test_configure_logs_at_warn_and_names_an_unknown_level` |
| `logging.level` in code (`ts/registry/config/index.ts:193`) | `Registry(log_level=...)` (`python/rivetkit/registry.py` `Registry`) | DIVERGENCE | Python applies the level to its own lines and to the Rust half's, where TypeScript 3.1.4 declares the option and never reads it. | `tests/test_logging.py::test_a_level_in_code_wins_over_the_variables`, `tests/test_telemetry.py::test_the_first_registrys_log_level_wins_over_the_variables` |
| `RIVET_LOG_TARGET`, `RIVET_LOG_TIMESTAMP` (`ts/utils/env-vars.ts:100`) | The same | PARITY | | `tests/test_logging.py::test_ts_and_target_follow_the_level_when_turned_on` |
| Core's log lines in logfmt, or Google Cloud JSON with `RUST_LOG_FORMAT=gcp`, with the `RUST_LOG_*` and `RIVET_LOG_TARGET` flags (`napi/lib.rs:117`) | The same, written to stderr (`src/telemetry.rs` `log_layer`) | DIVERGENCE | The Rust half writes to stderr, as Python's `logging` does by default, where the Node binding writes to stdout. | `tests/test_telemetry.py::test_rust_log_format_gcp_writes_google_cloud_json`, `tests/test_telemetry.py::test_rivet_log_target_adds_the_target` |
| `RIVET_LOG_ERROR_STACK` (`ts/common/utils.ts:143`) | The traceback is always written | DIVERGENCE | A Python log line keeps the traceback, as `logging` does by default. | `tests/test_logging.py::test_an_exception_is_the_quoted_traceback_on_the_same_line` |
| `registry.routes.prometheusMetrics()` (`ts/registry/index.ts:655`) | `registry.prometheus_metrics()` (`python/rivetkit/registry.py` `Registry.prometheus_metrics`) | PARITY | | `tests/engine/test_gateway_operations.py::test_metrics_are_the_prometheus_text_with_rivetkit_info` |
| Core renders the metrics in Rust (`napi/registry.rs:662`) | The same, and the render releases the GIL, so other Python threads run meanwhile (`src/telemetry.rs` `prometheus_metrics`) | PARITY | | `src/telemetry.rs` `prometheus_metrics` |
| `rivet_rivetkit_info` reports `runtime_type` `deployed` when `NODE_ENV` is `production` (`core/metrics.rs:56`) | The same, because core reads `NODE_ENV` for both SDKs | PARITY | | `core/metrics.rs:56` |
| Core's `rivet_rivetkit_actor_runtime_callback_duration_seconds` times each startup hook, labelled with the Node binding's names, such as `onWake` (`napi/napi_actor_events.rs:296`) | The same, with the same labels, so one dashboard serves actors of both SDKs | PARITY | | `tests/engine/test_gateway_tracing.py::test_core_times_each_startup_hook_under_the_node_bindings_name`, `tests/test_tracing.py::test_a_startup_hook_that_fails_is_timed_too` |
| OTLP span export from the `OTEL_*` variables (`napi/lib.rs:129`) | The same | PARITY | | `tests/engine/test_gateway_tracing.py::test_an_action_exports_a_span_named_actor_slash_action` |
| A drain after a signal exports the queued spans before the process ends (`ts/registry/index.ts:955`) | `start()` exports them once serving ended | PARITY | | `tests/engine/test_gateway_tracing.py::test_start_exports_the_queued_spans_before_the_host_exits` |
| `registry.shutdown()` exports the queued spans too (`ts/registry/index.ts:955`) | A host that awaits `serve()` itself calls `await rivetkit.shutdown_telemetry()` after its last `serve()` (`python/rivetkit/registry.py` `shutdown_telemetry`) | DIVERGENCE | Trace export belongs to the whole process, which can serve more than one registry, so `serve()` leaves it running. | `tests/engine/test_gateway_tracing.py::test_shutdown_telemetry_exports_the_queued_spans_of_a_host_that_awaits_serve` |
| The SQL, schedules and cron jobs of an action or a plain request belong to its span (`ts/registry/native.ts:5719`) | The same | PARITY | | `tests/engine/test_gateway_tracing.py::test_an_actions_sql_is_under_its_span_and_its_schedule_links_back_to_it`, `tests/engine/test_gateway_tracing.py::test_a_plain_requests_sql_is_under_its_span` |
| A `c.client()` call in an action or a plain request sends the caller's ray ID and trace context, and an action call gets a span of its own (`ts/registry/native.ts:4229`) | The same, including the rule that a `traceparent` or `tracestate` the caller passes to `fetch` or `stream` keeps both out (`python/rivetkit/client/_telemetry.py` `with_outbound`) | PARITY | | `tests/engine/test_gateway_tracing.py::test_an_actor_called_from_an_action_joins_its_trace_under_a_span_of_the_call`, `tests/test_tracing.py::test_a_plain_request_carries_the_trace_unless_its_own_headers_set_it` |
| A client call outside an actor sends the ray ID from OpenTelemetry baggage and the trace context of the program's active span (`ts/client/outbound-telemetry.ts:29`) | The same: the baggage entry `rivet.ray.id` is sent when it is at most 30 characters of letters, digits, `_` and `-`, as core accepts it (`python/rivetkit/client/_telemetry.py` `outbound_headers`) | PARITY | | `tests/engine/test_gateway_tracing.py::test_a_client_call_outside_an_actor_joins_the_active_span_with_the_ray_id_in_baggage`, `tests/test_tracing.py::test_a_ray_id_in_baggage_is_sent_only_as_core_accepts_it` |
| The active span's trace flags are sent as they are (`ts/common/otel-context.ts:58`) | Only its sampled flag is sent (`python/rivetkit/_otel.py` `active_span`) | DIVERGENCE | The OpenTelemetry SDK for JavaScript sets only the sampled flag, so a span it starts sends `00` or `01`. The SDK for Python also sets the random trace ID flag, so a sampled root span has the flags `03`. Core 3.1.4 rejects those flags, so the callee would start a trace of its own. Core keeps only the sampled flag of the flags it accepts. | `tests/test_tracing.py::test_a_call_from_a_root_span_sends_its_sampled_flag_alone` |
| An action or a plain request runs with Rivet's span as the active OpenTelemetry span, so a span the application starts in it nests under Rivet's (`ts/common/otel-context.ts:68`, `ts/registry/napi-runtime.ts:631`) | The same, in the event's task and the tasks it starts (`python/rivetkit/context.py` `enter`) | PARITY | | `tests/engine/test_gateway_tracing.py::test_an_application_span_in_an_action_is_under_its_span_and_over_its_sql`, `tests/test_tracing.py::test_a_span_the_application_starts_nests_under_the_span_of_its_action_or_request` |
| Work an action does while an application span is active, such as SQL, schedules, cron jobs and the span of a `c.client()` call, parents to that span (`ts/registry/napi-runtime.ts:283`, `napi/actor_context.rs:359`) | The same, through core's `ActorContext::with_application_span` (`python/rivetkit/context.py` `ActorContext._task_native`) | PARITY | | `tests/engine/test_gateway_tracing.py::test_an_application_span_in_an_action_is_under_its_span_and_over_its_sql`, `tests/test_tracing.py::test_work_under_an_application_span_goes_through_a_handle_bound_to_it` |
| `tracing.sampler` and per-action sample rates (`ts/actor/config.ts:1403`) | `ActorOptions(trace_sample_rate=..., action_trace_sample_rates={...})` (`python/rivetkit/actor.py` `ActorOptions.trace_sample_rate`) | PARITY | | `tests/engine/test_gateway_tracing.py::test_the_sample_rates_drop_one_actions_trace_and_keep_anothers` |

## Values and encodings

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| Values beyond JSON: `Uint8Array`, `bigint`, `Set`, `Map`, `Date`, `undefined` (`ts/common/encoding.ts:21`) | `bytes`, `int`, `set`, `dict`, `datetime`, `None` | PARITY | | `tests/engine/test_gateway_values.py::test_an_http_action_carries_values_beyond_json_both_ways` |
| Tagged values such as `["$BigInt", "1"]` are read back (`ts/common/encoding.ts:377`) | The same (`python/rivetkit/_codec.py`) | PARITY | | `tests/test_codec.py::test_tagged_values_decode_from_json_and_cbor` |
| Decoding walks each object that CBOR shared references put in many places once, and revives a cycle to a cycle (`ts/common/encoding.ts:409`) | The same (`python/rivetkit/_codec.py` `_revive`) | PARITY | | `tests/engine/test_gateway_values.py::test_shared_cbor_references_in_action_args_decode_at_once` |
| Values are written with the tags and the `$$` escape (`ts/common/encoding.ts:280`) | The same | PARITY | | `tests/test_codec.py::test_cbor_is_the_bytes_a_typescript_actor_sends` |
| The `json` encoding (`ts/serde.ts:39`) | `encoding="json"` | PARITY | | `tests/test_codec.py::test_json_is_the_text_a_typescript_client_sends` |
| The `cbor` encoding (`ts/serde.ts:50`) | `encoding="cbor"`, the default | PARITY | | `tests/test_codec.py::test_cbor_from_a_typescript_client_decodes_to_python_types` |
| The `bare` encoding, the client's default (`ts/client/config.ts:71`) | none | EXCLUDED | BARE needs code generated from Rivet's schemas. Core serves all three encodings to any client, so a Python client uses `cbor`. | |
| The client protocol v4 messages (`ts/client/actor-conn.ts:1538`) | The same (`python/rivetkit/client/_encoding.py`) | PARITY | | `tests/engine/test_gateway_values.py::test_a_connection_carries_values_beyond_json_both_ways` |

## Packaging

| TypeScript | Python | Status | Reason | Evidence |
| --- | --- | --- | --- | --- |
| Native builds for Linux with glibc and macOS, on x86_64 and arm64 (`pkg/rivetkit-napi/package.json:19`) | Wheels for the same four platforms, built by the CI job `wheel` and tested by the job `test` | PARITY | The Linux wheels were built with the CI job's commands and passed the tests in Debian containers on arm64 and x86_64, and the engine tests on arm64. The CI workflow itself has not run yet. | `.github/workflows/ci.yml` `wheel` |
| Native builds for Linux with musl (`pkg/rivetkit-napi/package.json:24`) | `musllinux_1_2` wheels for x86_64 and aarch64, built by the CI job `wheel` and tested on Alpine by the job `test-musl` | PARITY | Both wheels were built with the CI job's commands and passed the tests in Alpine containers on arm64 and x86_64. The CI workflow itself has not run yet. | `.github/workflows/ci.yml` `test-musl` |
| Native builds for Windows (`pkg/rivetkit-napi/package.json:24`) | none | NOT DONE | No Windows wheel is built, and nothing tests Windows. pip falls back to the source package, which needs a Rust toolchain to build. | |
| Type declarations (`pkg/rivetkit/package.json:27`) | `python/rivetkit/py.typed`, `python/rivetkit/_native.pyi`, and `mypy --strict` in CI | PARITY | | `python/rivetkit/py.typed` |
| The engine binary ships with the package, `@rivetkit/engine-cli` (`pkg/rivetkit/package.json:215`) | none | NOT DONE | No Python package ships the engine yet. For a local engine, set `RIVETKIT_ENGINE_AUTO_DOWNLOAD=1` to download it, or `RIVET_ENGINE_BINARY_PATH` to name one. | `tests/test_serve_config.py::test_binary_paths_and_auto_download_come_from_the_environment` |
| Published to npm as `rivetkit` 3.1.4 (`pkg/rivetkit/package.json:3`) | Not on PyPI | NOT DONE | No release workflow exists yet. Where and when to publish is the maintainer's decision. | |
| The Apache-2.0 license (`pkg/rivetkit/package.json:5`) | none | NOT DONE | The maintainer has not chosen a license yet. The wheel links Apache-2.0 `rivetkit-core`, whose license asks for a copy. | |

## Known gaps

These are the NOT DONE rows above:

- The inspector's web page at `/inspector/ui/` and the custom tabs' stylesheet at `/inspector/tab.css` answer 404: rivetkit-core 3.1.4 on crates.io ships without their files. The inspector's HTTP API works.
- No Windows wheel. Nothing builds or tests Windows, and pip falls back to the source package, which needs a Rust toolchain.
- No engine binary in the package. Set `RIVETKIT_ENGINE_AUTO_DOWNLOAD=1` or `RIVET_ENGINE_BINARY_PATH` for a local engine.
- Not on PyPI. No release workflow exists yet, and where and when to publish is the maintainer's decision.
- No license. The maintainer has not chosen one, and the wheel links Apache-2.0 `rivetkit-core`, whose license asks for a copy.
