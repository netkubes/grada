defmodule Grada.MixProject do
  use Mix.Project

  @version "0.2.1"
  @source_url "https://github.com/netkubes/grada"
  @description "A simple and fast pure-Elixir Kafka client"

  def project do
    [
      app: :grada,
      version: @version,
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      # test/support/*.exs are loaded by test_helper.exs
      test_ignore_filters: [&String.starts_with?(&1, "test/support/")],
      deps: deps(),
      package: package(),
      description: @description,
      name: "Grada",
      source_url: @source_url,
      homepage_url: @source_url,
      docs: docs(),
      dialyzer: [
        # cached in CI
        plt_local_path: "priv/plts",
        plt_core_path: "priv/plts",
        plt_add_apps: [:ssl, :public_key, :crypto, :telemetry_metrics]
      ]
    ]
  end

  def application do
    [
      extra_applications: [:logger, :ssl, :public_key, :crypto],
      mod: {Grada.Application, []},
      env: [
        # "host:port" strings, as in Java (keyword lists [host: h, port: p] also work)
        bootstrap_servers: [],
        # sent with every request: brokers log it and apply quotas by it
        client_id: "grada",
        # :plaintext, :ssl, :sasl_plaintext or :sasl_ssl
        security_protocol: :plaintext,
        # verify broker certificate when security_protocol is :ssl or :sasl_ssl
        # (OTP CA store + SNI)
        ssl_verify: true,
        # SASL: "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512" or "OAUTHBEARER";
        # username and password for the first three, and a {module, function,
        # args} returning {:ok, token} for OAUTHBEARER (Grada.Sasl)
        sasl_mechanism: "PLAIN",
        sasl_username: nil,
        sasl_password: nil,
        sasl_oauthbearer_token: nil,
        # metadata refresh interval
        metadata_max_age_ms: 30_000,
        socket_connection_setup_timeout_ms: 30_000,
        # after a failed connect, the next one to that broker waits this,
        # doubled on each failure up to the max (±20 % jitter)
        reconnect_backoff_ms: 50,
        reconnect_backoff_max_ms: 1_000,
        # time to stop idle connections
        connections_max_idle_ms: 60_000,
        # timeout for Kafka requests, also sent as the Produce request timeout
        request_timeout_ms: 30_000,
        # Erlang socket options (merged into TCP/TLS connect; can override ssl_verify)
        socket_opts: [],
        # manually assigned partitions, started on every metadata refresh:
        #   [topic: "test1", partitions: [0, 2, 4], start_at: :earliest]
        #   (partitions default to all; start_at :earliest, :latest (default) or :committed)
        assign: [],
        # consumer group for committed offsets and subscribe/3
        group_id: "grada",
        # how long a fetch waits for data (ms)
        fetch_max_wait_ms: 500,
        # bytes per Fetch response (all partitions of a broker) and per
        # partition in it
        fetch_max_bytes: 52_428_800,
        max_partition_fetch_bytes: 1_048_576,
        # :read_committed skips aborted transactions and reads only up to the
        # last stable offset; :read_uncommitted (the Java default) reads all
        isolation_level: :read_committed,
        # producer acks: 0, 1 or :all
        acks: :all,
        # same-epoch retries keep sequence numbers (needs acks: :all); an epoch
        # bump can write again a batch stored under the previous epoch
        enable_idempotence: true,
        # Produce requests in flight per connection (and batches per partition)
        max_in_flight_requests_per_connection: 5,
        # producer connections to each broker (Grada.Sender): Kafka handles one
        # request per connection at a time
        connections_per_broker: 1,
        # bytes the client's producers may hold unsent or unacknowledged, all
        # partitions together, before send/4 waits for room
        buffer_memory: 33_554_432,
        # max time send_sync waits for a record's ack, retries included
        delivery_timeout_ms: 120_000,
        # producer batching: flush after linger_ms or when batch_size bytes are queued
        linger_ms: 5,
        batch_size: 16_384,
        # largest Produce request; a record above it is rejected by send
        max_request_size: 1_048_576,
        # :none, :gzip, :snappy, :lz4 or :zstd; levels nil = codec default
        compression_type: :none,
        compression_gzip_level: nil,
        compression_lz4_level: nil,
        compression_zstd_level: nil
      ]
    ]
  end

  defp deps do
    [
      # Events per request and per batch (Grada.Telemetry)
      {:telemetry, "~> 1.3"},
      # Grada.Telemetry.metrics/0, for Prometheus or LiveDashboard reporters
      {:telemetry_metrics, "~> 1.0", optional: true},
      # a reporter to check those definitions with
      {:telemetry_metrics_prometheus_core, "~> 1.2", only: :test},
      # Optional NIF for CRC32-C (v2 record batches). Pure-Elixir fallback in Grada.Requests.
      {:crc32cer, "~> 0.1.10 or ~> 1.1", optional: true},
      # Optional NIFs for compression codecs (gzip uses OTP :zlib, no dep needed)
      {:snappyer, "~> 1.2", optional: true},
      {:lz4b, "~> 0.0.13", optional: true},
      {:ezstd, "~> 1.2", optional: true},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false}
    ]
  end

  defp package do
    %{
      licenses: ["Apache-2.0"],
      maintainers: ["Carlos González"],
      links: %{"GitHub" => @source_url},
      files: ~w(lib guides mix.exs README.md CHANGELOG.md LICENSE .formatter.exs)
    }
  end

  defp docs do
    [
      main: "introduction",
      name: "Grada",
      source_ref: "v#{@version}",
      source_url: @source_url,
      homepage_url: @source_url,
      extras: extras(),
      groups_for_extras: groups_for_extras(),
      groups_for_modules: groups_for_modules(),
      before_closing_body_tag: &before_closing_body_tag/1
    ]
  end

  defp before_closing_body_tag(:html) do
    """
    <script src="https://cdn.jsdelivr.net/npm/mermaid@10.9.3/dist/mermaid.min.js"></script>
    <script>
      document.addEventListener("DOMContentLoaded", function () {
        mermaid.initialize({
          startOnLoad: false,
          theme: document.body.className.includes("dark") ? "dark" : "default"
        });
        let id = 0;
        for (const codeEl of document.querySelectorAll("pre code.mermaid")) {
          const preEl = codeEl.parentElement;
          const graphDefinition = codeEl.textContent;
          const graphEl = document.createElement("div");
          const graphId = "mermaid-graph-" + id++;
          mermaid.render(graphId, graphDefinition).then(({svg, bindFunctions}) => {
            graphEl.innerHTML = svg;
            bindFunctions?.(graphEl);
            preEl.insertAdjacentElement("afterend", graphEl);
            preEl.remove();
          });
        }
      });
    </script>
    """
  end

  defp before_closing_body_tag(_), do: ""

  defp extras do
    [
      "README.md": [title: "Overview"],
      "CHANGELOG.md": [title: "Changelog"],
      "guides/introduction.md": [title: "Introduction", filename: "introduction"],
      "guides/installation.md": [title: "Installation"],
      "guides/quick-start.md": [title: "Quick Start", filename: "quick-start"],
      "guides/cheatsheet.cheatmd": [title: "Cheatsheet", filename: "cheatsheet"],
      "guides/tutorials/first-app.md": [title: "Your First Grada App", filename: "first-app"],
      "guides/tutorials/consumer-group-service.md": [
        title: "A Consumer Group Service",
        filename: "consumer-group-service"
      ],
      "guides/configuration.md": [title: "Configuration"],
      "guides/producing.md": [title: "Producing"],
      "guides/consuming.md": [title: "Consuming"],
      "guides/compression.md": [title: "Compression"],
      "guides/offsets-and-groups.md": [
        title: "Offsets & Consumer Groups",
        filename: "offsets-and-groups"
      ],
      "guides/tls.md": [title: "TLS & Security", filename: "tls"],
      "guides/administration.md": [title: "Administration", filename: "administration"],
      "guides/monitoring.md": [title: "Monitoring", filename: "monitoring"],
      "guides/howto/handling-errors.md": [title: "Handling Errors", filename: "handling-errors"],
      "guides/howto/testing-your-app.md": [
        title: "Testing Your App",
        filename: "testing-your-app"
      ],
      "guides/howto/performance-tuning.md": [
        title: "Performance Tuning",
        filename: "performance-tuning"
      ],
      "guides/howto/production.md": [title: "Running in Production", filename: "production"],
      "guides/howto/from-java.md": [title: "Coming from the Java Client", filename: "from-java"],
      "guides/howto/from-brod.md": [title: "Coming from brod", filename: "from-brod"],
      "guides/configuration-reference.md": [
        title: "Configuration Reference",
        filename: "configuration-reference"
      ],
      "guides/telemetry.md": [title: "Telemetry Reference", filename: "telemetry"],
      "guides/errors.md": [title: "Errors", filename: "errors"],
      "guides/testing/test-suite.md": [title: "Test Suite", filename: "test-suite"],
      "guides/testing/fault-injection.md": [title: "Fault Injection", filename: "fault-injection"],
      "guides/testing/kafka-system-tests.md": [
        title: "Kafka System Tests",
        filename: "kafka-system-tests"
      ],
      "guides/benchmarks.md": [title: "Benchmarks", filename: "benchmarks"],
      "guides/architecture.md": [title: "Architecture", filename: "architecture"],
      "guides/protocol.md": [title: "Kafka Protocol", filename: "protocol"],
      "guides/limitations.md": [title: "Limitations"]
    ]
  end

  defp groups_for_extras do
    [
      "Getting Started": [
        "guides/introduction.md",
        "guides/installation.md",
        "guides/quick-start.md",
        "guides/cheatsheet.cheatmd"
      ],
      Tutorials: [
        "guides/tutorials/first-app.md",
        "guides/tutorials/consumer-group-service.md"
      ],
      "Core Concepts": [
        "guides/configuration.md",
        "guides/producing.md",
        "guides/consuming.md",
        "guides/compression.md",
        "guides/offsets-and-groups.md",
        "guides/tls.md",
        "guides/administration.md",
        "guides/monitoring.md"
      ],
      "How-to Guides": [
        "guides/howto/handling-errors.md",
        "guides/howto/testing-your-app.md",
        "guides/howto/performance-tuning.md",
        "guides/howto/production.md",
        "guides/howto/from-java.md",
        "guides/howto/from-brod.md"
      ],
      Reference: [
        "guides/configuration-reference.md",
        "guides/telemetry.md",
        "guides/errors.md",
        "guides/limitations.md"
      ],
      Testing: [
        "guides/testing/test-suite.md",
        "guides/testing/fault-injection.md",
        "guides/testing/kafka-system-tests.md"
      ],
      Benchmarks: [
        "guides/benchmarks.md"
      ],
      "Under the Hood": [
        "guides/architecture.md",
        "guides/protocol.md"
      ]
    ]
  end

  # The public API first; the rest documents how Grada works, for
  # contributors (their functions are mostly hidden)
  defp groups_for_modules do
    [
      "Public API": [
        Grada,
        Grada.Admin,
        Grada.ConsumerRecord,
        Grada.RecordMetadata,
        Grada.Telemetry,
        Grada.Compression
      ],
      "Partition processes": [
        Grada.Producer,
        Grada.Consumer
      ],
      "Consumer groups": [
        Grada.Group.Consumer,
        Grada.Group.Coordinator,
        Grada.Group.Member,
        Grada.Group.Assignor
      ],
      Internals: [
        Grada.Application,
        Grada.Config,
        Grada.Service,
        Grada.ServiceSup,
        Grada.Connection,
        Grada.ConnectionSup,
        Grada.Sasl,
        Grada.Sender,
        Grada.ProducerSup,
        Grada.Fetcher,
        Grada.ConsumerSup,
        Grada.Groups,
        Grada.Group.Protocol,
        Grada.Encode,
        Grada.Decode,
        Grada.Util
      ]
    ]
  end
end
