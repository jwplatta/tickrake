# frozen_string_literal: true

require "spec_helper"
require "tmpdir"
require "json"

RSpec.describe Tickrake::Jobs::MarketHoursCache do
  let(:tmpdir) { Dir.mktmpdir }
  let(:logger) { instance_double(Logger, info: nil, warn: nil, error: nil) }
  let(:config) { instance_double(Tickrake::Config, data_dir: tmpdir) }
  let(:client) { double("schwab_client") }
  let(:client_factory) { instance_double(Tickrake::ClientFactory) }
  let(:runtime) do
    instance_double(
      Tickrake::Runtime,
      config: config,
      client_factory: client_factory,
      logger: logger
    )
  end
  let(:cache) { described_class.new(runtime) }

  let(:normal_hours_response) do
    {
      "equity" => {
        "EQ" => {
          "date" => "2026-12-23",
          "marketType" => "EQUITY",
          "product" => "EQ",
          "isOpen" => true,
          "sessionHours" => {
            "regularMarket" => [
              { "start" => "2026-12-23T09:30:00-05:00", "end" => "2026-12-23T16:00:00-05:00" }
            ]
          }
        }
      }
    }
  end

  let(:early_close_response) do
    {
      "equity" => {
        "EQ" => {
          "date" => "2026-12-24",
          "marketType" => "EQUITY",
          "product" => "EQ",
          "isOpen" => true,
          "sessionHours" => {
            "regularMarket" => [
              { "start" => "2026-12-24T09:30:00-05:00", "end" => "2026-12-24T13:00:00-05:00" }
            ]
          }
        }
      }
    }
  end

  let(:closed_response) do
    {
      "equity" => {
        "EQ" => {
          "date" => "2026-12-25",
          "marketType" => "EQUITY",
          "product" => "EQ",
          "isOpen" => false,
          "sessionHours" => nil
        }
      }
    }
  end

  after { FileUtils.rm_rf(tmpdir) }

  describe "#regular_market_end_minutes" do
    context "on a normal trading day" do
      let(:date) { Date.new(2026, 12, 23) }

      it "fetches market hours and returns 16:00 as minutes" do
        allow(client_factory).to receive(:build).and_return(client)
        allow(client).to receive(:get_market_hours)
          .with(["equity", "option"], date: date, return_data_objects: false)
          .and_return(normal_hours_response)

        result = cache.regular_market_end_minutes(date)

        expect(result).to eq(960) # 16:00 = 960 minutes
      end

      it "writes the response to disk" do
        allow(client_factory).to receive(:build).and_return(client)
        allow(client).to receive(:get_market_hours).and_return(normal_hours_response)

        cache.regular_market_end_minutes(date)

        path = File.join(tmpdir, "market_hours", "2026", "12", "23.json")
        expect(File.exist?(path)).to be true
      end

      it "reads from disk on the second call without re-fetching" do
        allow(client_factory).to receive(:build).and_return(client)
        allow(client).to receive(:get_market_hours).and_return(normal_hours_response)

        cache.regular_market_end_minutes(date)

        expect(client_factory).not_to receive(:build)
        cache2 = described_class.new(runtime)
        result = cache2.regular_market_end_minutes(date)
        expect(result).to eq(960)
      end

      it "returns in-memory cached value without re-reading disk" do
        allow(client_factory).to receive(:build).and_return(client)
        allow(client).to receive(:get_market_hours).and_return(normal_hours_response)

        cache.regular_market_end_minutes(date)

        expect(File).not_to receive(:exist?)
        cache.regular_market_end_minutes(date)
      end
    end

    context "on an early-close day (Christmas Eve)" do
      let(:date) { Date.new(2026, 12, 24) }

      it "returns 13:00 as minutes" do
        allow(client_factory).to receive(:build).and_return(client)
        allow(client).to receive(:get_market_hours)
          .with(["equity", "option"], date: date, return_data_objects: false)
          .and_return(early_close_response)

        result = cache.regular_market_end_minutes(date)

        expect(result).to eq(780) # 13:00 = 780 minutes
      end
    end

    context "on a market holiday" do
      let(:date) { Date.new(2026, 12, 25) }

      it "returns nil when no regular market session hours are present" do
        allow(client_factory).to receive(:build).and_return(client)
        allow(client).to receive(:get_market_hours).and_return(closed_response)

        result = cache.regular_market_end_minutes(date)

        expect(result).to be_nil
      end
    end

    context "when the fetch fails" do
      let(:date) { Date.new(2026, 12, 23) }

      it "returns nil and logs a warning" do
        allow(client_factory).to receive(:build).and_raise(StandardError, "network error")
        expect(logger).to receive(:warn).with(/failed to load\/fetch market hours/)

        result = cache.regular_market_end_minutes(date)

        expect(result).to be_nil
      end
    end
  end
end
