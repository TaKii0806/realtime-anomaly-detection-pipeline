{% snapshot snp_detector_config %}

{{
    config(
        target_schema = 'marts',
        unique_key = 'config_key',
        strategy = 'check',
        check_cols = ['threshold', 'window_size']
    )
}}
    SELECT * FROM {{ source('ops', 'detector_config') }}
    
{% endsnapshot %}