# encoding: utf-8
Gem::Specification.new do |s|
  s.name          = "logstash-output-zerobus"
  s.version       = "0.1.0"
  s.licenses      = ["Apache-2.0"]
  s.summary       = "Logstash output plugin for Zerobus Ingest (REST), one table per output"
  s.description   = "Writes Logstash events to one Databricks Zerobus Ingest table through the REST insert endpoint, with a table-scoped OAuth client-credentials token."
  s.authors       = ["Databricks"]
  s.homepage      = "https://github.com/databricks-solutions/zerobus-ingest-examples"
  s.require_paths = ["lib"]

  s.files = Dir["lib/**/*", "spec/**/*", "*.gemspec", "Gemfile", "README.md", "LICENSE*"]
  s.metadata = { "logstash_plugin" => "true", "logstash_group" => "output" }

  # Only the Logstash plugin API at runtime. Logstash 9.5.7 bundles 2.1.16.
  s.add_runtime_dependency "logstash-core-plugin-api", "= 2.1.16"
  # Test-only. rspec and the gems it installs are pinned to the versions in Logstash 9.5.7's Gemfile.lock.
  s.add_development_dependency "rspec", "= 3.13.2"
  s.add_development_dependency "rspec-core", "= 3.13.7"
  s.add_development_dependency "rspec-expectations", "= 3.13.6"
  s.add_development_dependency "rspec-mocks", "= 3.13.9"
  s.add_development_dependency "rspec-support", "= 3.13.8"
  s.add_development_dependency "diff-lcs", "= 1.6.2"
end
