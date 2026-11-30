{#
Copyright (c) 2022-present Snowplow Analytics Ltd. All rights reserved.
This program is licensed to you under the Snowplow Personal and Academic License Version 1.0,
and you may not use this file except in compliance with the Snowplow Personal and Academic License Version 1.0.
You may obtain a copy of the Snowplow Personal and Academic License Version 1.0 at https://docs.snowplow.io/personal-and-academic-license-1.0/
#}

{% macro media_event_filter(event_names, v2_event_names=none) %}
  {% if v2_event_names == 'iglu_central' %}
    {% set v2_event_names = [
      'ad_break_end_event', 'ad_break_start_event', 'ad_click_event',
      'ad_complete_event', 'ad_pause_event', 'ad_quartile_event',
      'ad_resume_event', 'ad_skip_event', 'ad_start_event',
      'buffer_end_event', 'buffer_start_event', 'end_event',
      'error_event', 'fullscreen_change_event', 'pause_event',
      'percent_progress_event', 'picture_in_picture_change_event', 'ping_event',
      'play_event', 'playback_rate_change_event', 'quality_change_event',
      'ready_event', 'seek_end_event', 'seek_start_event',
      'volume_change_event'
    ] %}
  {% elif v2_event_names is string %}
    {{ exceptions.raise_compiler_error("snowplow__media_v2_event_names must be iglu_central, a list of event names, or null.") }}
  {% endif %}
  {{ return({
    'event_names': event_names,
    'event_vendor': 'com.snowplowanalytics.snowplow.media',
    'vendor_event_names': v2_event_names
  }) }}
{% endmacro %}

{% macro event_name_filter(event_names) %}
  {{ snowplow_utils.event_scan_filter(snowplow_media_player.media_event_filter(event_names)) }}
{% endmacro %}
