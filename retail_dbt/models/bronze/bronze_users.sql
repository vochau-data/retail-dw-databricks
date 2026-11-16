-- Bronze: doc file JSON khach hang (users) tu Volume, giu nguyen du lieu goc
-- Lan dau: nap tat ca file. Cac lan sau: chi nap file CHUA nap

select
    *,
    _metadata.file_path              as _source_file,      -- file goc
    _metadata.file_modification_time as _file_modified_at,
    current_timestamp()              as _ingested_at       -- luc nap vao Bronze
from read_files(
    '{{ var("landing_path") }}/users/',
    format => 'json'
)
{% if is_incremental() %}
where _metadata.file_path not in (select distinct _source_file from {{ this }})
{% endif %}