# Deploy a client update

## Prepare a canary

1. Pin the package version in a small group of application instances. Keep the previous application
   build and configuration available for rollback. For 1.4.0, check the
   [cluster upgrade steps](use-cluster.md#upgrade-from-130) for **every** seed.
2. Run the application with its deployment runtime, certificate trust store, DNS and ACL policy
   against a test deployment. [Enable TLS](connect-over-tls.md) and check the names the client
   actually uses after [endpoint mapping](use-cluster.md#translate-announced-endpoints).
   Exercise routing to every primary and confirm the application accepts only approved destinations.
3. Rehearse a certificate change on a disposable deployment. Establish a connection, rotate the
   server certificate, then open a fresh connection using the deployed trust policy. Confirm an
   untrusted replacement fails. If the owner reaches `Faulted`, correct the configuration and
   create a new owner. An existing healthy socket alone cannot verify the new certificate.
4. Choose [limits](../reference/client-options.md) from observed reply sizes, batch sizes and
   concurrency. Include discovery in the connection budget and application retries in the total
   request budget. Test slow replies and cancellation on the disposable deployment.

## Compare the canary with the previous build

Compare the same workload and observation window. Record request latency, timeouts, connection
attempts, reconnects, admitted operations, server client counts and process memory. For standalone
owners, [enable telemetry](collect-telemetry.md). For subscriptions, monitor queue drops and
recovery gaps. Rebuild invalidated local caches before serving cached values again.

Log [delivery status and reply metadata](handle-errors.md) without keys, values or server messages.
Pause rollout if error rates or latency exceed your service limits, if established streams stop
recovering, or if resource counts keep climbing after load subsides. Run
[disruptive tests](run-resilience-tests.md) only on isolated fixtures.

## Roll back

Stop admitting new work to the canary. Drain admitted calls within the application's shutdown
budget, dispose clients and restore the previous application build with its matching configuration.
Reconcile writes marked `MayHaveBeenSent` against application state before considering a retry.
Verify fresh connections, routed reads, subscription delivery and resource counts after rollback.
