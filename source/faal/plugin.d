/// faal plugin implementation — configurable failure modes for chaos testing.
///
/// Failure modes are selected via the "failure_mode" config key during Initialize.
/// The plugin boots normally so QNTX can connect, then misbehaves as configured.
module faal.plugin;

import faal.proto;
import faal.grpc;
import faal.log;
import faal.version_ : PLUGIN_NAME, PLUGIN_VERSION;

import core.thread : Thread;
import core.time : dur;
import core.stdc.stdlib : exit;

// ---------------------------------------------------------------------------
// Failure modes
// ---------------------------------------------------------------------------

enum FailureMode {
    none,                // behave normally
    crash_once,          // crash on first launch, work on second (disk marker)
    crash_before_health, // exit before Health can respond
    crash_after_health,  // respond to Health once, then exit on next RPC
    hang_on_initialize,  // block forever on Initialize
    slow_responses,      // delay every RPC response
    bad_metadata,        // return corrupt Metadata
    random,              // pick a random misbehavior per RPC
    test_ats,            // test ATS gRPC endpoint during Initialize
    ats_flood,           // continuously create attestations on a timer
    read_flood,          // continuously query attestations on a timer
    rw_flood,            // interspersed reads and writes on a timer
    linger_on_stop,      // stall Health after the first, and outlive the node's stop
}

// ---------------------------------------------------------------------------
// Plugin state
// ---------------------------------------------------------------------------

struct PluginState {
    FailureMode mode = FailureMode.none;
    int delayMs = 3000;          // delay for slow_responses mode
    bool healthResponded = false; // tracks first health response for crash_after_health
    bool initialized = false;
    string[string] config;
    int rpcCount = 0;            // total RPCs served, for random mode seeding
    int lingerMs = 15000;        // how long linger_on_stop's output outlives a stop
}

private __gshared PluginState state;

// ---------------------------------------------------------------------------
// Mode parsing
// ---------------------------------------------------------------------------

private FailureMode parseMode(string s) {
    if (s == "none")                return FailureMode.none;
    if (s == "crash_once")          return FailureMode.crash_once;
    if (s == "crash_before_health") return FailureMode.crash_before_health;
    if (s == "crash_after_health")  return FailureMode.crash_after_health;
    if (s == "hang_on_initialize")  return FailureMode.hang_on_initialize;
    if (s == "slow_responses")      return FailureMode.slow_responses;
    if (s == "bad_metadata")        return FailureMode.bad_metadata;
    if (s == "random")              return FailureMode.random;
    if (s == "test_ats")            return FailureMode.test_ats;
    if (s == "ats_flood")           return FailureMode.ats_flood;
    if (s == "read_flood")          return FailureMode.read_flood;
    if (s == "rw_flood")            return FailureMode.rw_flood;
    if (s == "linger_on_stop")      return FailureMode.linger_on_stop;
    return FailureMode.none;
}

// ---------------------------------------------------------------------------
// Random misbehavior (for fuzzing mode)
// ---------------------------------------------------------------------------

/// Simple deterministic "random" based on rpcCount — no imports needed.
private FailureMode randomFailure() {
    // Skip none and random itself from the options
    FailureMode[] options = [
        FailureMode.crash_before_health,
        FailureMode.crash_after_health,
        FailureMode.slow_responses,
        FailureMode.bad_metadata,
    ];
    auto idx = state.rpcCount % options.length;
    return options[idx];
}

/// Apply pre-RPC failure effects. Returns true if the RPC should be skipped.
private bool applyFailure(string rpcName) {
    state.rpcCount++;
    auto mode = state.mode;

    if (mode == FailureMode.random) {
        mode = randomFailure();
        logInfo("[faal] random mode selected %s for RPC %s (#%d)",
                modeStr(mode), rpcName, state.rpcCount);
    }

    final switch (mode) {
        case FailureMode.none:
            return false;

        case FailureMode.crash_once:
            // Handled at startup in initialize(), not per-RPC
            return false;

        case FailureMode.crash_before_health:
            if (rpcName == "Health") {
                logInfo("[faal] crash_before_health: exiting before Health response");
                exit(1);
            }
            return false;

        case FailureMode.crash_after_health:
            if (rpcName == "Health" && !state.healthResponded) {
                state.healthResponded = true;
                return false; // allow first health check
            }
            if (state.healthResponded && rpcName != "Metadata") {
                logInfo("[faal] crash_after_health: exiting on RPC %s after first health", rpcName);
                exit(1);
            }
            return false;

        case FailureMode.hang_on_initialize:
            if (rpcName == "Initialize") {
                logInfo("[faal] hang_on_initialize: blocking forever");
                while (true) {
                    Thread.sleep(dur!"hours"(1));
                }
            }
            return false;

        case FailureMode.slow_responses:
            logInfo("[faal] slow_responses: delaying %dms before %s", state.delayMs, rpcName);
            Thread.sleep(dur!"msecs"(state.delayMs));
            return false;

        case FailureMode.bad_metadata:
            return false; // handled in metadata() directly

        case FailureMode.random:
            return false; // already resolved above

        case FailureMode.test_ats:
            return false; // handled in initialize()

        case FailureMode.ats_flood:
            return false; // handled in initialize()

        case FailureMode.read_flood:
            return false; // handled in initialize()

        case FailureMode.rw_flood:
            return false; // handled in initialize()

        case FailureMode.linger_on_stop:
            if (rpcName == "Health") {
                if (!state.healthResponded) {
                    state.healthResponded = true;
                    return false; // the first Health is answered: it loads
                }
                logInfo("[faal] linger_on_stop: stalling %s for %dms", rpcName, state.delayMs);
                Thread.sleep(dur!"msecs"(state.delayMs));
            }
            return false;
    }
}

private string modeStr(FailureMode m) {
    final switch (m) {
        case FailureMode.none:                return "none";
        case FailureMode.crash_once:          return "crash_once";
        case FailureMode.crash_before_health: return "crash_before_health";
        case FailureMode.crash_after_health:  return "crash_after_health";
        case FailureMode.hang_on_initialize:  return "hang_on_initialize";
        case FailureMode.slow_responses:      return "slow_responses";
        case FailureMode.bad_metadata:        return "bad_metadata";
        case FailureMode.random:              return "random";
        case FailureMode.test_ats:            return "test_ats";
        case FailureMode.ats_flood:           return "ats_flood";
        case FailureMode.read_flood:          return "read_flood";
        case FailureMode.rw_flood:            return "rw_flood";
        case FailureMode.linger_on_stop:      return "linger_on_stop";
    }
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

MetadataResponse metadata() {
    applyFailure("Metadata");

    MetadataResponse resp;

    if (state.mode == FailureMode.bad_metadata) {
        // Return garbage — wrong name, empty version, nonsense fields
        resp.name        = "\xFF\xFE\x00garbage";
        resp.version_    = "";
        resp.qntxVersion = ">=999.999.999";
        resp.description = "\x00\x01\x02\x03";
        resp.author      = "";
        resp.license     = "";
        logInfo("[faal] bad_metadata: returning corrupt Metadata");
        return resp;
    }

    resp.name        = PLUGIN_NAME;
    resp.version_    = PLUGIN_VERSION;
    resp.qntxVersion = ">= 0.1.0";
    resp.description = "Chaos testing plugin — configurable failure modes";
    resp.author      = "QNTX";
    resp.license     = "MIT";
    return resp;
}

// ---------------------------------------------------------------------------
// Initialize / Shutdown
// ---------------------------------------------------------------------------

InitializeResponse initialize(ref const InitializeRequest req) {
    state.config = cast(string[string])req.config;

    // Read failure mode from config
    if ("failure_mode" in state.config) {
        state.mode = parseMode(state.config["failure_mode"]);
    }

    // Read delay for slow_responses mode
    if ("delay_ms" in state.config) {
        import std.conv : to;
        try {
            state.delayMs = state.config["delay_ms"].to!int;
        } catch (Exception) {
            state.delayMs = 3000;
        }
    }

    if (state.mode == FailureMode.linger_on_stop) {
        import std.conv : to;
        if ("delay_ms" !in state.config) state.delayMs = 30000;
        if ("linger_ms" in state.config) {
            try {
                state.lingerMs = state.config["linger_ms"].to!int;
            } catch (Exception) {
                state.lingerMs = 15000;
            }
        }
        lingerOnTerm(state.lingerMs);
    }

    logInfo("[faal] Initialize: mode=%s delay=%dms", modeStr(state.mode), state.delayMs);

    // test_ats: call GenerateAndCreateAttestation via gRPC during init
    if (state.mode == FailureMode.test_ats) {
        auto endpoint = req.atsStoreEndpoint;
        auto token = req.authToken;
        logInfo("[faal] test_ats: ATS endpoint=%s token=%dB", endpoint, token.length);

        if (endpoint.length == 0) {
            logError("[faal] test_ats: no ats_store_endpoint provided");
        } else if (token.length == 0) {
            logError("[faal] test_ats: no auth_token provided");
        } else {
            import faal.grpc : grpcCall;

            // Build GenerateAttestationRequest
            auto cmd = AttestationCommand();
            cmd.subjects = ["faal-test"];
            cmd.predicates = ["ats-probe"];
            cmd.contexts = ["chaos-test"];
            cmd.actorsNamed.names = ["faal"];
            cmd.now = true;
            cmd.source = "faal";
            cmd.sourceVersion = PLUGIN_VERSION;

            auto request = GenerateAttestationRequest();
            request.authToken = token;
            request.command = cmd;

            auto requestBytes = encode(request);
            logInfo("[faal] test_ats: sending %d bytes to %s", requestBytes.length, endpoint);

            auto responseBytes = grpcCall(
                endpoint,
                "/protocol.ATSStoreService/GenerateAndCreateAttestation",
                requestBytes,
                10_000
            );

            if (responseBytes is null) {
                logError("[faal] test_ats: RPC returned null (timeout or connection failure)");
            } else {
                auto resp = decode!GenerateAttestationResponse(responseBytes);
                if (resp.success) {
                    logInfo("[faal] test_ats: SUCCESS — attestation created");
                } else {
                    logError("[faal] test_ats: FAILED — %s", resp.error);
                }
            }
        }
    }

    // ats_flood: spawn background thread that continuously creates attestations
    if (state.mode == FailureMode.ats_flood) {
        auto endpoint = req.atsStoreEndpoint;
        auto token = req.authToken;
        int intervalMs = state.delayMs; // reuse delay_ms config, default 3000

        if ("flood_interval_ms" in state.config) {
            import std.conv : to;
            try {
                intervalMs = state.config["flood_interval_ms"].to!int;
            } catch (Exception) {
                intervalMs = 100;
            }
        }

        if (endpoint.length > 0 && token.length > 0) {
            logInfo("[faal] ats_flood: starting — interval=%dms endpoint=%s", intervalMs, endpoint);

            auto floodThread = new Thread({
                int count = 0;
                while (true) {
                    count++;
                    auto cmd = AttestationCommand();
                    cmd.subjects = ["faal-flood"];
                    cmd.predicates = ["ats-flood"];
                    cmd.contexts = ["chaos-test"];
                    cmd.actorsNamed.names = ["faal"];
                    cmd.now = true;
                    cmd.source = "faal";
                    cmd.sourceVersion = PLUGIN_VERSION;

                    auto request = GenerateAttestationRequest();
                    request.authToken = token;
                    request.command = cmd;

                    auto requestBytes = encode(request);

                    import faal.grpc : grpcCall;
                    auto responseBytes = grpcCall(
                        endpoint,
                        "/protocol.ATSStoreService/GenerateAndCreateAttestation",
                        requestBytes,
                        5_000
                    );

                    if (responseBytes is null) {
                        logError("[faal] ats_flood #%d: RPC timeout", count);
                    } else {
                        auto resp = decode!GenerateAttestationResponse(responseBytes);
                        if (resp.success) {
                            if (count % 100 == 0)
                                logInfo("[faal] ats_flood: %d attestations created", count);
                        } else {
                            logError("[faal] ats_flood #%d: %s", count, resp.error);
                        }
                    }

                    Thread.sleep(dur!"msecs"(intervalMs));
                }
            });
            floodThread.isDaemon = true;
            floodThread.start();
        } else {
            logError("[faal] ats_flood: no endpoint or token — skipping");
        }
    }

    // read_flood: spawn background thread that continuously queries attestations
    if (state.mode == FailureMode.read_flood) {
        auto endpoint = req.atsStoreEndpoint;
        auto token = req.authToken;
        int intervalMs = 10;

        if ("flood_interval_ms" in state.config) {
            import std.conv : to;
            try {
                intervalMs = state.config["flood_interval_ms"].to!int;
            } catch (Exception) {
                intervalMs = 100;
            }
        }

        if (endpoint.length > 0 && token.length > 0) {
            logInfo("[faal] read_flood: starting — interval=%dms endpoint=%s", intervalMs, endpoint);

            auto readThread = new Thread({
                int count = 0;
                while (true) {
                    count++;

                    auto filter = AttestationFilter();
                    filter.predicates = ["ats-flood"];
                    filter.contexts = ["chaos-test"];
                    filter.limit = int.max;
                    filter.unboundedStart = true;
                    filter.unboundedEnd = true;

                    auto request = GetAttestationsRequest();
                    request.authToken = token;
                    request.filter = filter;

                    auto requestBytes = encode(request);

                    import faal.grpc : grpcCall;
                    auto responseBytes = grpcCall(
                        endpoint,
                        "/protocol.ATSStoreService/GetAttestations",
                        requestBytes,
                        5_000
                    );

                    if (responseBytes is null) {
                        logError("[faal] read_flood #%d: RPC timeout", count);
                    } else {
                        auto resp = decode!GetAttestationsResponse(responseBytes);
                        if (resp.success) {
                            if (count % 100 == 0)
                                logInfo("[faal] read_flood: %d queries completed", count);
                        } else {
                            logError("[faal] read_flood #%d: %s", count, resp.error);
                        }
                    }

                    Thread.sleep(dur!"msecs"(intervalMs));
                }
            });
            readThread.isDaemon = true;
            readThread.start();
        } else {
            logError("[faal] read_flood: no endpoint or token — skipping");
        }
    }

    // rw_flood: interspersed reads and writes
    if (state.mode == FailureMode.rw_flood) {
        auto endpoint = req.atsStoreEndpoint;
        auto token = req.authToken;
        int intervalMs = 10;

        if ("flood_interval_ms" in state.config) {
            import std.conv : to;
            try {
                intervalMs = state.config["flood_interval_ms"].to!int;
            } catch (Exception) {
                intervalMs = 10;
            }
        }

        if (endpoint.length > 0 && token.length > 0) {
            logInfo("[faal] rw_flood: starting — interval=%dms endpoint=%s", intervalMs, endpoint);

            auto rwThread = new Thread({
                int count = 0;
                while (true) {
                    count++;
                    import faal.grpc : grpcCall;

                    if (count % 2 == 1) {
                        // Odd: write
                        auto cmd = AttestationCommand();
                        cmd.subjects = ["faal-flood"];
                        cmd.predicates = ["ats-flood"];
                        cmd.contexts = ["chaos-test"];
                        cmd.actorsNamed.names = ["faal"];
                        cmd.now = true;
                        cmd.source = "faal";
                        cmd.sourceVersion = PLUGIN_VERSION;

                        auto request = GenerateAttestationRequest();
                        request.authToken = token;
                        request.command = cmd;

                        auto responseBytes = grpcCall(
                            endpoint,
                            "/protocol.ATSStoreService/GenerateAndCreateAttestation",
                            encode(request),
                            5_000
                        );

                        if (responseBytes is null) {
                            logError("[faal] rw_flood W#%d: RPC timeout", count);
                        } else {
                            auto resp = decode!GenerateAttestationResponse(responseBytes);
                            if (!resp.success)
                                logError("[faal] rw_flood W#%d: %s", count, resp.error);
                        }
                    } else {
                        // Even: read
                        auto filter = AttestationFilter();
                        filter.predicates = ["ats-flood"];
                        filter.contexts = ["chaos-test"];
                        filter.limit = int.max;
                        filter.unboundedStart = true;
                        filter.unboundedEnd = true;

                        auto request = GetAttestationsRequest();
                        request.authToken = token;
                        request.filter = filter;

                        auto responseBytes = grpcCall(
                            endpoint,
                            "/protocol.ATSStoreService/GetAttestations",
                            encode(request),
                            5_000
                        );

                        if (responseBytes is null) {
                            logError("[faal] rw_flood R#%d: RPC timeout", count);
                        } else {
                            auto resp = decode!GetAttestationsResponse(responseBytes);
                            if (!resp.success)
                                logError("[faal] rw_flood R#%d: %s", count, resp.error);
                        }
                    }

                    if (count % 200 == 0)
                        logInfo("[faal] rw_flood: %d ops completed", count);

                    Thread.sleep(dur!"msecs"(intervalMs));
                }
            });
            rwThread.isDaemon = true;
            rwThread.start();
        } else {
            logError("[faal] rw_flood: no endpoint or token — skipping");
        }
    }

    // crash_once: crash on first launch, work on second
    if (state.mode == FailureMode.crash_once) {
        import std.file : exists, write, remove;
        enum marker = "/tmp/faal-crash-once";
        if (!exists(marker)) {
            write(marker, "1");
            logInfo("[faal] crash_once: first launch, wrote marker, crashing");
            exit(1);
        } else {
            remove(marker);
            logInfo("[faal] crash_once: second launch, marker found, proceeding normally");
        }
    }

    applyFailure("Initialize");

    state.initialized = true;

    InitializeResponse resp;
    // faal declares no routes, and serves no sigils.
    resp.sigilsFrom = SIGILS_FROM_NONE;
    return resp;
}

// ---------------------------------------------------------------------------
// 「[Opus 5.5] linger_on_stop: what the node stops outlives the stop」
// ---------------------------------------------------------------------------

// "they dont come back?"
//
// 「[Opus 5.5] On k, a plugin stopped under memory pressure took longer than the node's 5s」
// 「[Opus 5.5] to be gone, and the node never launched it again. This mode makes that stop:」
// 「[Opus 5.5] on SIGTERM a child in a session of its own keeps faal's output open for」
// 「[Opus 5.5] linger_ms, so the node's SIGKILL of faal's group does not reach it and the」
// 「[Opus 5.5] node's wait for the process outlasts its 5s.」

private __gshared uint lingerSeconds = 15;

extern (C) private void lingered(int) nothrow @nogc {
    import core.sys.posix.unistd : fork, setsid, sleep, _exit;
    if (fork() == 0) {
        setsid();
        sleep(lingerSeconds);
        _exit(0);
    }
    _exit(0);
}

// 「[Thole] QNTX launches a plugin in the node's own process group (no Setpgid), so its」
// 「[Thole] stop's group SIGTERM finds no group and the plugin is sent SIGINT. On devkq,」
// 「[Thole] faal caught only SIGTERM, died on SIGINT, and every stop was quick. Both linger.」
private void lingerOnTerm(int lingerMs) {
    import core.sys.posix.signal : sigaction, sigaction_t, sigemptyset, SIGINT, SIGTERM;
    lingerSeconds = lingerMs <= 0 ? 0 : cast(uint)((lingerMs + 999) / 1000);
    sigaction_t act;
    act.sa_handler = &lingered;
    sigemptyset(&act.sa_mask);
    act.sa_flags = 0;
    if (sigaction(SIGTERM, &act, null) != 0 || sigaction(SIGINT, &act, null) != 0) {
        logError("[faal] linger_on_stop: SIGTERM and SIGINT handlers were not installed");
        return;
    }
    logInfo("[faal] linger_on_stop: a stop is outlived by %ds", lingerSeconds);
}

void shutdown() {
    logInfo("[faal] Shutdown");
    state.initialized = false;
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

HealthResponse health() {
    applyFailure("Health");

    HealthResponse resp;
    resp.healthy = true;
    resp.message = "faal mode=" ~ modeStr(state.mode);
    resp.details["version"] = PLUGIN_VERSION;
    resp.details["mode"]    = modeStr(state.mode);
    resp.details["rpcs"]    = intToStr(state.rpcCount);
    return resp;
}

// ---------------------------------------------------------------------------
// HTTP request handling
// ---------------------------------------------------------------------------

HTTPResponse handleHTTP(ref const HTTPRequest req) {
    applyFailure("HandleHTTP");

    auto path = req.path;

    if (req.method == "GET" && path == "/status") {
        auto json = `{"name":"` ~ PLUGIN_NAME ~
                    `","version":"` ~ PLUGIN_VERSION ~
                    `","mode":"` ~ modeStr(state.mode) ~
                    `","rpcs":` ~ intToStr(state.rpcCount) ~ `}`;
        return jsonResponse(200, json);
    }

    HTTPResponse resp;
    resp.statusCode = 404;
    resp.body_ = cast(ubyte[])(`{"error":"not found: ` ~ path ~ `"}`);
    resp.headers = [httpHeader("Content-Type", "application/json")];
    return resp;
}

// ---------------------------------------------------------------------------
// Element definition (none — faal is headless)
// ---------------------------------------------------------------------------

ElementDefResponse registerElements() {
    ElementDefResponse resp;
    return resp;
}

// ---------------------------------------------------------------------------
// RPC dispatcher
// ---------------------------------------------------------------------------

void registerHandlers(ref GrpcServer server) {
    server.registerHandler("/protocol.DomainPluginService/Metadata", (const ubyte[] _) {
        auto resp = metadata();
        return encode(resp);
    });

    server.registerHandler("/protocol.DomainPluginService/Initialize", (const ubyte[] data) {
        auto req = decode!InitializeRequest(data);
        auto resp = initialize(req);
        return encode(resp);
    });

    server.registerHandler("/protocol.DomainPluginService/Shutdown", (const ubyte[] _) {
        shutdown();
        return encode(ShutdownResponse(true));
    });

    server.registerHandler("/protocol.DomainPluginService/HandleHTTP", (const ubyte[] data) {
        auto req = decode!HTTPRequest(data);
        auto resp = handleHTTP(req);
        return encode(resp);
    });

    server.registerHandler("/protocol.DomainPluginService/Health", (const ubyte[] _) {
        auto resp = health();
        return encode(resp);
    });

    server.registerHandler("/protocol.DomainPluginService/ConfigSchema", (const ubyte[] _) {
        ConfigSchemaResponse resp;
        auto field = (string description, string otherwise) =>
            ConfigFieldSchema("string", description, otherwise, false);
        resp.fields["failure_mode"]      = field("none|crash_once|crash_before_health|crash_after_health|hang_on_initialize|slow_responses|bad_metadata|random|test_ats|ats_flood|read_flood|rw_flood|linger_on_stop", "none");
        resp.fields["delay_ms"]          = field("Delay in milliseconds for slow_responses mode, and how long linger_on_stop stalls each Health after the first (30000 there)", "3000");
        resp.fields["linger_ms"]         = field("How long linger_on_stop's output outlives the node's stop, in milliseconds", "15000");
        resp.fields["flood_interval_ms"] = field("Interval between attestations in ats_flood mode, in milliseconds", "100");
        return encode(resp);
    });

    server.registerHandler("/protocol.DomainPluginService/RegisterElements", (const ubyte[] _) {
        auto resp = registerElements();
        return encode(resp);
    });

    server.registerHandler("/protocol.DomainPluginService/ExecuteJob", (const ubyte[] data) {
        applyFailure("ExecuteJob");
        ExecuteJobResponse resp;
        resp.success = false;
        resp.error = "faal does not support jobs";
        return encode(resp);
    });
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

private HTTPHeader httpHeader(string name, string value) {
    HTTPHeader h;
    h.name = name;
    h.values = [value];
    return h;
}

private HTTPResponse jsonResponse(int status, string body_) {
    HTTPResponse resp;
    resp.statusCode = status;
    resp.body_ = cast(ubyte[])body_;
    resp.headers = [httpHeader("Content-Type", "application/json")];
    return resp;
}

/// int to string without std.conv (avoids template bloat in hot path).
private string intToStr(int n) {
    import std.conv : to;
    return n.to!string;
}

unittest {
    assert(parseMode("linger_on_stop") == FailureMode.linger_on_stop);
    assert(modeStr(FailureMode.linger_on_stop) == "linger_on_stop");
}
