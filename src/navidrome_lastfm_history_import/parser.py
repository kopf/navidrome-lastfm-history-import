import json
from pathlib import Path
from typing import Dict, List, Any, Tuple, Generator, Optional
from collections import defaultdict

class Parser:
    def __init__(self, json_path: Path):
        self.json_path = json_path

    def iter_scrobbles(self, since_ts: Optional[int] = None, until_ts: Optional[int] = None) -> Generator[Dict[str, Any], None, None]:
        """
        Yields scrobbles from the JSON file, optionally filtered by Unix-millisecond timestamp.
        """
        with open(self.json_path, 'r') as f:
            data = json.load(f)
            
        if isinstance(data, list):
            pages = data
        elif isinstance(data, dict):
            pages = [data]
        else:
            pages = []

        for page in pages:
            tracks = page.get('track', [])
            if isinstance(tracks, dict):
                tracks = [tracks]
            for track in tracks:
                uts_str = track.get('date', {}).get('uts')
                if not uts_str:
                    continue
                timestamp_ms = int(uts_str) * 1000
                
                if since_ts is not None and timestamp_ms < since_ts:
                    continue
                if until_ts is not None and timestamp_ms > until_ts:
                    continue
                    
                yield track

    def get_import_data(
        self, 
        since_ts: Optional[int] = None, 
        until_ts: Optional[int] = None
    ) -> List[Tuple[Tuple[str, str, str], Dict[str, Any]]]:
        """
        Returns aggregated track stats with latest timestamps in Unix milliseconds.
        """
        aggregated = defaultdict(lambda: {'count': 0, 'latest_timestamp_ms': 0})
        for track_data in self.iter_scrobbles(since_ts=since_ts, until_ts=until_ts):
            artist = track_data.get('artist', {}).get('#text', '')
            album = track_data.get('album', {}).get('#text', '')
            title = track_data.get('name', '')
            timestamp_ms = int(track_data.get('date', {}).get('uts', 0)) * 1000
            
            key = (artist, album, title)
            aggregated[key]['count'] += 1
            if timestamp_ms > aggregated[key]['latest_timestamp_ms']:
                aggregated[key]['latest_timestamp_ms'] = timestamp_ms
        return list(aggregated.items())
