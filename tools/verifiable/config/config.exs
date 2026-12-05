import Config

# stdout carries the JSON event protocol; logs must go to stderr
config :logger, :default_handler, config: [type: :standard_error]
