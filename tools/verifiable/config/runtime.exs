import Config

config :logger, level: String.to_atom(System.get_env("VERIFIABLE_LOG", "warning"))
