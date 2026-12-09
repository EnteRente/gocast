---
title: Backfill audio for existing recordings
---

`tumlive backfill-audio` generates audio-only playlists for recordings that predate automatic audio generation. It covers camera, presentation and combined views, including uploads and reachable HTTP(S) archives. A recording keeps its existing viewing permissions.

## Try one course

Deploy the server with the audio rendition tables and runners with VOD audio support first. Run the command from the GoCast server container or host with its database configuration and runner TLS credentials. Keep the regular server running to resolve sources and receive job results.

1. Preview course 42. The command lists each recorded view and its outcome. A preview only reads the database.

   ```sh
   ./tumlive backfill-audio -course 42
   ```

2. Choose a stream ID from the preview and process it. In the development Compose stack, prefix the command with `docker compose exec tum-live`.

   ```sh
   ./tumlive backfill-audio -course 42 -stream 123 -apply
   ```

3. Open the recording as a viewer who has access. Select **Audio only** on the processed view. Seek forward and check in the browser's Network panel that the new segments come from its audio playlist. Verify that a viewer without course access still cannot open a restricted recording.

4. Process the course and inspect its summary. Once the pilot succeeds, omit the course filter to process the archive.

   ```sh
   ./tumlive backfill-audio -course 42 -apply
   ./tumlive backfill-audio -apply
   ```

Each invocation reads up to 100 streams at a time and waits for one recording view to finish before submitting the next. The runner also shares its `MAX_POSTPROCESSING` limit with other post-processing jobs.

## Read the report and resume

The JSON report identifies each stream and view. The summary counts outcomes and dispatch attempts. A dry run shows `would_queue` for missing audio, `would_retry` for a failed conversion and `pending` for work already in flight.

| Apply outcome | What to do |
| --- | --- |
| `ready`, `already_ready` | Audio is published for the current video. Another pass skips it. |
| `no_audio` | The source has no audio track. Video remains available. Another pass skips it until the source changes. |
| `failed` | Inspect the runner's log for that stream and view. Restore access or repair the media, then rerun the command. |
| `unsupported` | Check the stored playlist. The runner needs an HTTP(S) source. An empty view in the report means the recording has no playlist. |
| `changed` | The recording or job changed during the scan. Rerun to inspect its current state. |

GoCast tracks uploads that replace a video at the same URL. If an external archive overwrites media at the same URL, use the `generateAudioVOD` admin API to request fresh audio for that view.

Press Ctrl-C to stop submitting jobs. A runner that accepted a job can finish it after the command exits. Run the same command again to rescan, skip published audio and wait for pending work. A dispatch error or a wait timeout stops the pass and returns a nonzero exit status. A completed apply pass also exits nonzero if it reports failed, unsupported or changed views.

The default wait is two hours per view. Use `-wait 4h` for a long queue. If a runner lost a job, use the generation from the pending-job log after checking that the runner stopped processing it. This retries just that generation. A delayed result from the old job cannot publish over its replacement.

```sh
./tumlive backfill-audio -stream 123 -apply -retry-pending GENERATION
```

## Estimate storage and traffic

Budget per recording view. For example, a 60-second HLS fixture with a 128 kbit/s AAC track contained 6.07 MB of video and audio segments and playlist data. Its audio-only output used 1.06 MB, about 64 MB per hour at that rate. The runner copies an AAC track at its original bitrate. It encodes other supported audio codecs at 128 kbit/s. A remote source also incurs reads of the original media, including probing and any retries. Measure a representative course before expanding the run.

Completed audio lives under the view's `audio/` directory on VOD storage. An interrupted or superseded job can leave unreferenced files. For manual cleanup, drain active jobs and their notifications, allow existing playback tokens to expire, and compare candidates against **all** published `audio_renditions.playlist_url` values before removing obsolete audio directories. Preserve the source video and every currently referenced rendition.
