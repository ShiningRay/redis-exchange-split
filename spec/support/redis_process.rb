# frozen_string_literal: true

require 'fileutils'
require 'tmpdir'
require 'redis'

module SplitSpec
  # Owns one disposable redis-server process with AOF durability. Tests may kill
  # it, restart it, or wipe its data directory to rehearse data loss. It never
  # touches the shared Redis used by the rest of the suite.
  class RedisProcess
    attr_reader :dir, :socket_path, :pid

    def initialize
      @dir = Dir.mktmpdir('split-redis-')
      @socket_path = File.join(@dir, 'redis.sock')
      @log_path = File.join(@dir, 'redis.log')
      @pid = nil
      start
    end

    def start
      raise "already running: #{pid}" if running?

      @pid = Process.spawn(
        'redis-server',
        '--port', '0',
        '--unixsocket', socket_path,
        '--dir', dir,
        '--appendonly', 'yes',
        '--appendfsync', 'always',
        '--save', '',
        out: @log_path,
        err: @log_path
      )
      wait_until_ready
      self
    end

    def running?
      return false unless pid

      Process.kill(0, pid)
      true
    rescue Errno::ESRCH
      false
    end

    # Abrupt stop: no graceful save, modelling a process or host loss.
    def kill!
      return unless pid

      Process.kill('KILL', pid)
      Process.wait(pid)
    rescue Errno::ESRCH, Errno::ECHILD
      nil
    ensure
      @pid = nil
      FileUtils.rm_f(socket_path)
    end

    def restart!
      kill! if running?
      start
    end

    # Simulates losing acknowledged writes: kill the process and remove every
    # persistence artifact before restarting.
    def wipe_and_restart!
      kill!
      FileUtils.rm_rf(File.join(dir, 'appendonlydir'))
      %w[appendonly.aof dump.rdb].each { |name| FileUtils.rm_f(File.join(dir, name)) }
      start
    end

    def redis
      Redis.new(path: socket_path)
    end

    def cleanup
      kill! if running?
      FileUtils.remove_entry(dir) if File.directory?(dir)
    end

    private

    def wait_until_ready
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5
      loop do
        client = nil
        begin
          client = redis
          return if client.ping == 'PONG'
        rescue Redis::BaseConnectionError
          nil
        ensure
          client&.close
        end

        raise "redis did not start: #{log_tail}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

        sleep 0.02
      end
    end

    def log_tail
      File.exist?(@log_path) ? File.read(@log_path).lines.last(10).join : 'no log'
    end
  end
end
