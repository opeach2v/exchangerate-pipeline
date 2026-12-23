from os import getenv
from urllib.parse import urlsplit

import requests
from dotenv import load_dotenv

load_dotenv()


class ExchangeRates:
    def __init__(self):
        url = (getenv('SUPABASE_URL') or '').strip().rstrip('/')
        api_key = (getenv('SUPABASE_API_KEY') or '').strip()
        project_url = urlsplit(url)
        if (
            project_url.scheme != 'https' or not project_url.hostname
            or project_url.path or project_url.query or project_url.fragment
            or project_url.username is not None
        ):
            raise RuntimeError('SUPABASE_URL에 Supabase 프로젝트의 HTTPS 주소를 설정하세요.')
        if not api_key:
            raise RuntimeError('SUPABASE_API_KEY에 Supabase 서버용 키를 설정하세요.')

        self.url = f'{url}/rest/v1/exchange_rate'
        self.headers = {'apikey': api_key}
        if api_key.count('.') == 2:
            self.headers['Authorization'] = f'Bearer {api_key}'

    def _request(self, method, params, *, rows=None, prefer=None):
        headers = dict(self.headers)
        if prefer:
            headers['Prefer'] = prefer
        try:
            response = requests.request(
                method, self.url, params=params, headers=headers, json=rows,
                timeout=(10, 30), allow_redirects=False,
            )
        except requests.RequestException as error:
            raise RuntimeError(f'Supabase exchange_rate 연결 실패: {type(error).__name__}') from None
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f'Supabase exchange_rate {method} 실패: HTTP {response.status_code}')
        return response

    def select(self, **params):
        return self._request('GET', params).json()

    def upsert(self, rows, *, preserve_existing=False):
        if not rows:
            return 0

        params = {'on_conflict': 'date,currency'}
        prefer = 'missing=default,resolution=merge-duplicates,return=minimal'
        if preserve_existing:
            params['select'] = 'date'
            prefer = 'missing=default,resolution=ignore-duplicates,return=representation'

        response = self._request('POST', params, rows=rows, prefer=prefer)
        return len(response.json()) if preserve_existing else len(rows)
