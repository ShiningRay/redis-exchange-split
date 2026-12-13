# frozen_string_literal: true

require_relative 'lib/redis_exchange/split/version'

Gem::Specification.new do |spec|
  spec.name = 'redis-exchange-split'
  spec.version = RedisExchange::Split::VERSION
  spec.authors = ['ShiningRay']

  spec.summary = 'Two-Redis matching and eventually consistent settlement engine'
  spec.description = 'A separate Ruby gem that isolates matching from balances with durable holds, ' \
                     'settlement outbox events, idempotent settlement, and explicit recovery semantics.'
  spec.homepage = 'https://github.com/ShiningRay/redis-exchange-split'
  spec.license = 'MIT'
  spec.required_ruby_version = '>= 3.2'
  spec.metadata['rubygems_mfa_required'] = 'true'

  spec.files = Dir.chdir(File.expand_path(__dir__)) do
    Dir['lib/**/*.rb'] + Dir['redis_scripts/*.lua'] + [
      'README.md',
      'LICENSE',
      'docs/proposal.md',
      'docs/architecture.md',
      'docs/implementation-plan.md',
      'docs/failure-matrix.md',
      'docs/test-scenarios.md',
      'docs/runbook.md',
      'CHANGELOG.md'
    ]
  end
  spec.require_paths = ['lib']

  spec.add_dependency 'redis', '>= 5.0', '< 6.0'
end
