WITH bookings_cte AS (
  SELECT DISTINCT

    -- Generate date_id
    {{ dbt_utils.generate_surrogate_key([
      'arrival_date_year',
      'arrival_date_month',
      'arrival_date_day_of_month'
    ]) }} AS date_id,

    -- Generate hotel_room_id
    {{ dbt_utils.generate_surrogate_key([
      'hotel',
      'reserved_room_type'
    ]) }} AS hotel_room_id,

    -- Generate guest_id (casted boolean needs to be in string)
    {{ dbt_utils.generate_surrogate_key([
      "COALESCE(country, 'Unknown')",
      "COALESCE(CAST(is_repeated_guest AS STRING), 'Unknown')",
      "COALESCE(customer_type, 'Unknown')"
    ]) }} AS guest_id,

    -- Generate booking_detail_id
    {{ dbt_utils.generate_surrogate_key([
      "COALESCE(market_segment, 'Unknown')",
      "COALESCE(distribution_channel, 'Unknown')",
      "COALESCE(meal, 'Unknown')",
      "COALESCE(deposit_type, 'Unknown')",
      "COALESCE(reservation_status, 'Unknown')"
    ]) }} AS booking_detail_id,

    -- Generate entity_id
    {{ dbt_utils.generate_surrogate_key([
      "COALESCE(CAST(company AS STRING), 'Unknown')",
      "COALESCE(CAST(agent AS STRING), 'Unknown')"
    ]) }} AS entity_id,

    -- Measures
    is_canceled = 1 AS is_canceled,
    lead_time,
    stays_in_weekend_nights,
    stays_in_week_nights,
    adults,
    SAFE_CAST(children AS INT64) AS children, -- "NA" becomes NULL
    babies,
    booking_changes,
    previous_cancellations,
    previous_bookings_not_canceled,
    days_in_waiting_list,
    adr,
    required_car_parking_spaces,
    total_of_special_requests,
    reservation_status_date

  FROM {{ source('bookings', 'raw_bookings') }}
)
SELECT
  -- The source has no booking number, so the key covers every column of the row
  {{ dbt_utils.generate_surrogate_key([
    'date_id',
    'hotel_room_id',
    'guest_id',
    'booking_detail_id',
    'entity_id',
    'is_canceled',
    'lead_time',
    'stays_in_weekend_nights',
    'stays_in_week_nights',
    'adults',
    'children',
    'babies',
    'booking_changes',
    'previous_cancellations',
    'previous_bookings_not_canceled',
    'days_in_waiting_list',
    'adr',
    'required_car_parking_spaces',
    'total_of_special_requests',
    'reservation_status_date'
  ]) }} AS booking_id,
  date_id,
  hotel_room_id,
  guest_id,
  booking_detail_id,
  entity_id,
  is_canceled,
  lead_time,
  stays_in_weekend_nights,
  stays_in_week_nights,
  adults,
  children,
  babies,
  booking_changes,
  previous_cancellations,
  previous_bookings_not_canceled,
  days_in_waiting_list,
  adr,
  required_car_parking_spaces,
  total_of_special_requests,
  reservation_status_date
FROM bookings_cte
