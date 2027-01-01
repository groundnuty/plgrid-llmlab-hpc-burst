package lifecycle

// d3Config is the Reconciler's Config for HBEP-259 PR D3's fake-client rows: the credentials directory.
func d3Config(dir string) Config { return Config{CredentialsDir: dir} }
