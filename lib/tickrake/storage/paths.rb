# frozen_string_literal: true

require "tzinfo"

module Tickrake
  module Storage
    class Paths
      def initialize(config)
        @config = config
        @symbol_normalizer = Tickrake::Core::SymbolNormalizer.new
      end

      def candle_path(provider:, symbol:, frequency:, date: nil, candles: nil, provider_definition: nil)
        resolved_provider_def = provider_definition || @config.provider_definition(provider)
        token = sanitize_symbol(symbol, provider_definition: resolved_provider_def)
        target_date = if date
                        date
                      elsif candles && (first_candle = Array(candles).first)
                        first_candle.respond_to?(:utc_datetime) ? first_candle.utc_datetime.to_date : (first_candle.respond_to?(:datetime) ? first_candle.datetime.to_date : nil)
                      end
        target_date ||= Date.today
        d = target_date.is_a?(Date) ? target_date : (target_date.respond_to?(:utc) ? target_date.utc.to_date : Date.iso8601(target_date.to_s))
        File.join(
          provider_candles_dir(provider),
          d.strftime("%Y"),
          d.strftime("%m"),
          d.strftime("%d"),
          frequency.to_s,
          "#{token}.csv"
        )
      end

      def option_sample_path(provider:, symbol:, expiration_date:, timestamp:, root: nil)
        selected_root = root || symbol
        filename_timestamp = option_snapshot_filename_time(timestamp)
        File.join(
          provider_options_dir(provider),
          filename_timestamp.strftime("%Y"),
          filename_timestamp.strftime("%m"),
          filename_timestamp.strftime("%d"),
          [
            sanitize_symbol(selected_root),
            "exp#{expiration_date.iso8601}",
            filename_timestamp.strftime("%Y-%m-%d_%H-%M-%S")
          ].join("_") + ".csv"
        )
      end

      def level_one_path(provider:, symbol:, flush_start:, provider_definition: nil)
        File.join(
          level_one_dir(provider, flush_start),
          "#{sanitize_symbol(symbol, provider_definition: provider_definition)}.ndjson"
        )
      end

      def level_one_dir(provider, date)
        File.join(
          @config.data_dir,
          "level_one",
          provider.to_s,
          date.utc.strftime("%Y"),
          date.utc.strftime("%m"),
          date.utc.strftime("%d")
        )
      end

      def order_book_path(provider:, symbol:, flush_start:, provider_definition: nil)
        File.join(
          order_book_dir(provider, flush_start),
          "#{sanitize_symbol(symbol, provider_definition: provider_definition)}.ndjson"
        )
      end

      def order_book_dir(provider, date)
        File.join(
          @config.data_dir,
          "order_book",
          provider.to_s,
          date.utc.strftime("%Y"),
          date.utc.strftime("%m"),
          date.utc.strftime("%d")
        )
      end

      def economic_events_path(source:, category:, event_date:)
        File.join(
          @config.data_dir,
          "economic_events",
          source.to_s,
          category.to_s,
          event_date.strftime("%Y"),
          event_date.strftime("%m"),
          "#{event_date.strftime("%d")}.ndjson"
        )
      end

      def market_hours_path(date:)
        File.join(
          @config.data_dir,
          "market_hours",
          date.strftime("%Y"),
          date.strftime("%m"),
          "#{date.strftime("%d")}.json"
        )
      end

      def fundamentals_path(provider:, sample_date:)
        File.join(
          @config.data_dir,
          "fundamentals",
          provider.to_s,
          sample_date.strftime("%Y"),
          sample_date.strftime("%m"),
          "#{sample_date.strftime("%d")}.ndjson"
        )
      end

      def option_samples_dir(provider:, sample_date:)
        File.join(
          provider_options_dir(provider),
          sample_date.strftime("%Y"),
          sample_date.strftime("%m"),
          sample_date.strftime("%d")
        )
      end

      private

      def option_snapshot_filename_time(timestamp)
        timezone_name = @config.option_snapshot_filename_timezone.to_s
        return timestamp.utc if timezone_name.empty? || timezone_name.casecmp("utc").zero?

        TZInfo::Timezone.get(timezone_name).utc_to_local(timestamp.utc)
      end

      def provider_candles_dir(provider)
        File.join(@config.candles_dir, provider.to_s)
      end

      def provider_options_dir(provider)
        File.join(@config.options_dir, provider.to_s)
      end

      def sanitize_symbol(symbol, provider_definition: nil)
        @symbol_normalizer.storage_token(symbol, provider_definition: provider_definition)
      end
    end
  end
end
