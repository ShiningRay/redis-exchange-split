# frozen_string_literal: true

require 'rspec'
require 'redis_exchange/split'

Dir[File.expand_path('support/**/*.rb', __dir__)].sort.each { |file| require file }

RSpec.configure do |config|
  config.disable_monkey_patching!
  config.order = :defined

  config.include SplitSpec::Helpers

  config.expect_with :rspec do |expectations|
    expectations.syntax = :expect
  end
end
