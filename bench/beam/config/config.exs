import Config
config :logger, :default_handler, config: [type: :standard_error]
config :logger, level: :warning
config :kafka_ex, disable_default_worker: true
