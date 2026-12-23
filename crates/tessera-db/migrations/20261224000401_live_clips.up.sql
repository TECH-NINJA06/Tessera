-- Phase 5 live clipping: a clip cut from a live DVR window carries its segment table (the session's revision has no
-- index.json until the recording commits). The stream id outlives the stream: the clip plays from its recording.
ALTER TABLE clips ADD COLUMN live_stream_id uuid, ADD COLUMN segment_index jsonb;
CREATE INDEX clips_live_stream ON clips (live_stream_id, id) WHERE live_stream_id IS NOT NULL;
