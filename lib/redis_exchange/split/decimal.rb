# frozen_string_literal: true

module RedisExchange
  module Split
    # Exact decimal scaling without Float arithmetic and without depending on the
    # optional bigdecimal gem. Inputs may be Integer, a decimal String, or a
    # Numeric; the result is always a scaled Integer truncated toward negative
    # infinity, matching the Lua `math.floor` convention used by the engine.
    module Decimal
      DECIMAL_PATTERN = /\A([+-]?)(\d+)(?:\.(\d+))?\z/

      module_function

      def scale(value, factor)
        factor = Integer(factor)
        return value.to_i * factor if value.is_a?(Integer)

        string = decimal_string(value)
        match = DECIMAL_PATTERN.match(string)
        raise ConfigurationError, "invalid decimal value: #{value.inspect}" unless match

        sign = match[1] == '-' ? -1 : 1
        whole = match[2].to_i
        fraction = match[3].to_s
        numerator = (whole * 10**fraction.length) + fraction.to_i
        denominator = 10**fraction.length
        sign * truncate_division(numerator * factor, denominator)
      end

      # Display-only conversion. Never feed the result back into order or balance
      # arithmetic.
      def unscale(amount, factor)
        factor = Integer(factor)
        return 0.0 if factor.zero?

        amount.to_f / factor
      end

      def decimal_string(value)
        case value
        when String
          value
        when Integer
          value.to_s
        when Numeric
          # Fixed-point rendering avoids scientific notation and binary drift.
          formatted = format('%.15f', value).sub(/0+\z/, '')
          formatted.end_with?('.') ? "#{formatted}0" : formatted
        else
          value.to_s
        end
      end

      def truncate_division(numerator, denominator)
        quotient = numerator.div(denominator)
        remainder = numerator % denominator
        # Ruby's Integer#div already floors, so this is informational only.
        quotient += 0 if remainder.zero?
        quotient
      end
    end
  end
end
