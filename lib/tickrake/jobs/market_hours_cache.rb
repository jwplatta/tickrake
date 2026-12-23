# frozen_string_literal: true

require "fileutils"
require "json"
require "time"

module Tickrake
  module Jobs
    class MarketHoursCache
      def initialize(runtime)
        @runtime = runtime
        @cache = {}
      end

      # Returns the regular equity market close as local minutes-since-midnight,
      # or nil if the market is closed or the data cannot be fetched.
      def regular_market_end_minutes(date)
        return @cache[date] if @cache.key?(date)

        @cache[date] = load_or_fetch(date)
      end

      private

      def load_or_fetch(date)
        path = storage_paths.market_hours_path(date: date)
        write_market_hours(date, path) unless File.exist?(path)
        parse_end_minutes(path)
      rescue Exception => e # rubocop:disable Lint/RescueException
        @runtime.logger.warn("MarketHoursCache: failed to load/fetch market hours for #{date}: #{e.message}")
        nil
      end

      def write_market_hours(date, path)
        client = @runtime.client_factory.build
        data = client.get_market_hours(["equity", "option"], date: date, return_data_objects: false)
        FileUtils.mkdir_p(File.dirname(path))
        tmp = "#{path}.tmp"
        File.write(tmp, JSON.generate(data))
        File.rename(tmp, path)
        @runtime.logger.info("MarketHoursCache: fetched and cached market hours for #{date} to #{path}")
      end

      def parse_end_minutes(path)
        data = JSON.parse(File.read(path), symbolize_names: false)
        period = data.dig("equity", "EQ", "sessionHours", "regularMarket", 0)
        return nil unless period

        end_time = Time.parse(period["end"])
        (end_time.hour * 60) + end_time.min
      end

      def storage_paths
        @storage_paths ||= Tickrake::Storage::Paths.new(@runtime.config)
      end
    end
  end
end
