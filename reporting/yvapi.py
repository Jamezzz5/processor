import os
import sys
import jwt
import time
import json
import uuid
import logging
import requests
import pandas as pd
import datetime as dt
import reporting.utils as utl
import reporting.vmcolumns as vmc

config_path = utl.config_path


class YvApi(object):
    # id.b2b.yahooinc.com stopped resolving; Yahoo's DSP setup guide
    # (help.yahooinc.com/dsp-api/docs/setup-access-guide) now issues
    # tokens from ZTS, which rejects an issuer without this prefix.
    b2b_url = 'https://id.b2b.yahooincapis.com/zts/v1'
    token_url = '{}/oauth2/token'.format(b2b_url)
    aud = b2b_url
    client_prefix = 'idb2b.dsp.dspapi.'
    token_scope = 'api-client'
    max_attempts = 3
    retry_sleep = 30
    request_timeout = 60
    schedule_url = 'http://api-sched-v3.admanagerplus.yahoo.com'
    report_url = '{}/yamplus_api/extreport/'.format(schedule_url)
    ad_manager_url = 'https://dspapi.admanagerplus.yahoo.com'
    ad_ids_url = '/traffic/advertisers'
    campaigns_url = '/traffic/campaigns'
    start_time_str = "T00:00:00-08:00"
    end_time_str = "T23:59:59-08:00"
    default_config_file_name = 'yzapi.json'

    def __init__(self):
        self.config = None
        self.config_file = None
        self.client_id = None
        self.client_secret = None
        self.advertiser = None
        self.campaign_filter = None
        self.config_list = None
        self.header = None
        self.access_token = None
        self.df = pd.DataFrame()
        self.r = None
        self.jwt_token = None
        self.report_id = None
        self.url = None

    def input_config(self, config):
        if str(config) == 'nan':
            logging.error('Config file name not in vendor matrix.  '
                          'Aborting.')
            sys.exit(0)
        logging.info(
            'Loading Yahoo DSP - Verizon config file: {}'.format(config))
        self.config_file = os.path.join(utl.config_path, config)
        self.load_config()
        return self.check_config()

    def load_config(self):
        try:
            with open(self.config_file, 'r') as f:
                config = json.load(f)
        except IOError:
            logging.error('{} not found.  Aborting.'.format(self.config_file))
            sys.exit(0)
        self.load_config_dict(config)

    def load_config_dict(self, config):
        """Populate credentials from an in-memory dict, bypassing the
        config file load (used by the app-layer credential vault).
        ``advertiser`` may be absent when the dict is a pooled
        credential rather than a card.

        :param config: dict in yzapi.json shape
        """
        self.config = config
        self.client_id = config.get('client_id', '')
        self.client_secret = config.get('client_secret', '')
        advertiser = config.get('advertiser')
        blank = utl.blank_config_keys([('advertiser', advertiser)])
        self.advertiser = '' if blank else int(advertiser)
        self.config_list = [('client_id', self.client_id),
                            ('client_secret', self.client_secret),
                            ('advertiser', self.advertiser)]
        self.campaign_filter = config.get('campaign', self.campaign_filter)

    def check_config(self):
        return utl.check_blank_config(
            self.config_list, self.config_file, 'Yahoo DSP')

    def make_request(self, method, url, attempt=1, **kwargs):
        """Sends one request, retrying when the connection breaks.

        A DNS failure, refused connection, timeout or truncated body
        would otherwise escape ``get_data`` and ``importhandler``
        re-raises it, ending the whole processor run on one vendor.

        :param method: 'get' or 'post'
        :param url: the url to request
        :param attempt: current attempt, incremented on each retry
        :param kwargs: passed through to requests
        :returns: the response, or None once max_attempts is exhausted
        """
        try:
            r = requests.request(method, url, timeout=self.request_timeout,
                                 **kwargs)
        except (requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as e:
            msg = 'Connection to {} broken on attempt {} of {}'.format(
                url, attempt, self.max_attempts)
            if attempt >= self.max_attempts:
                logging.warning('{} - aborting: {}'.format(msg, e))
                return None
            logging.warning('{} - retrying in {}s: {}'.format(
                msg, self.retry_sleep, e))
            time.sleep(self.retry_sleep)
            r = self.make_request(method, url, attempt + 1, **kwargs)
        return r

    def set_header(self):
        """Mints a token and builds the auth header from it.

        :returns: True when the header is set, False when no token
            could be minted - the caller skips this card
        """
        token = self.get_token()
        if not token:
            return False
        self.access_token = token['access_token']
        self.header = {"X-Auth-Method": "OAuth2",
                       "X-Auth-Token": self.access_token}
        logging.info('Header set with access token')
        return True

    def client_issuer(self):
        """The JWT ``iss``/``sub``: the client id under ZTS's prefix.

        Cards saved before the ZTS move hold the bare id, so the prefix
        is added only when it is missing.
        """
        client_id = str(self.client_id)
        if client_id.startswith(self.client_prefix):
            return client_id
        return '{}{}'.format(self.client_prefix, client_id)

    def get_token(self):
        """Exchanges a client-assertion JWT for an access token.

        :returns: the token response dict, or None when the endpoint is
            unreachable or refuses the credentials
        """
        logging.info('Retrieving access token')
        token_header = {"Content-Type": "application/x-www-form-urlencoded",
                        "Accept": "application/json"}
        assertion = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
        jwt_header = {
            "alg": "HS256",
            "typ": "jwt"
        }
        issuer = self.client_issuer()
        now = time.time()
        jwt_payload = {
            "aud": self.aud,
            "iss": issuer,
            "sub": issuer,
            "exp": now + 600,
            "iat": now,
            "jti": str(uuid.uuid4())
        }
        jwt_token = jwt.encode(payload=jwt_payload, key=self.client_secret,
                               headers=jwt_header)
        self.jwt_token = jwt_token
        params = {
            "grant_type": "client_credentials",
            "client_assertion_type": assertion,
            "client_assertion": jwt_token,
            "scope": self.token_scope,
            "realm": "dsp"}
        r = self.make_request('post', self.token_url, data=params,
                              headers=token_header)
        if r is None:
            logging.warning('Could not reach the Yahoo token endpoint.')
            return None
        try:
            token = r.json()
        except json.decoder.JSONDecodeError as e:
            logging.warning('Token response not json. Error: {} '
                            'Response: {}'.format(e, r.text))
            return None
        if 'access_token' not in token:
            logging.warning('No access token in response: {}'.format(token))
            return None
        logging.info('Access token retrieved')
        return token

    @staticmethod
    def format_dates(sd, ed):
        sd = dt.datetime.strftime(sd, '%Y-%m-%d')
        ed = dt.datetime.strftime(ed, '%Y-%m-%d')
        return sd, ed

    @staticmethod
    def date_check(sd, ed):
        if sd > ed or sd == ed:
            logging.warning('Start date greater than or equal to end date.'
                            'Start date was set to end date.')
            sd = ed - dt.timedelta(days=1)
        return sd, ed

    def get_data_default_check(self, sd, ed):
        if sd is None:
            sd = dt.datetime.today() - dt.timedelta(days=2)
        if ed is None:
            ed = dt.datetime.today() + dt.timedelta(days=1)
        if dt.datetime.today().date() == ed.date():
            ed += dt.timedelta(days=1)
        sd, ed = self.date_check(sd, ed)
        return sd, ed

    def check_file(self, download_url, attempt=1):
        r = self.make_request('get', download_url, headers=self.header)
        if r is None:
            return False, r
        if 'status' in r.json() and r.json()['status'] == 'Success':
            return True, r
        else:
            logging.info('Report unavailable.  Attempt {}.  '
                         'Response: {}'.format(attempt, r.json()))
            time.sleep(30)
            return False, r

    def get_report(self, download_url):
        report_status = False
        r = None
        for x in range(1, 101):
            report_status, r = self.check_file(download_url, attempt=x)
            if report_status or r is None:
                break
        if not report_status:
            logging.warning('Report could not download returning blank df.')
            return None
        logging.info('Report available.  Downloading.')
        if 'url' in r.json():
            df = pd.read_csv(r.json()['url'])
        else:
            logging.warning('Url not in response likely no rows, '
                            'returning blank df.')
            df = pd.DataFrame()
        return df

    def request_report(self, sd, ed):
        sd_time = '{}{}'.format(sd, self.start_time_str)
        ed_time = '{}{}'.format(ed, self.end_time_str)
        payload = {
            "reportOption": {
                "timezone": "America/Los_Angeles",
                "currency": 4,
                "dimensionTypeIds": [4, 5, 6, 7, 8, 34, 39],
                "metricTypeIds": [1, 2, 23, 25, 26, 27, 28,
                                  29, 44, 109, 110, 138],
                "accountIds": [self.advertiser]
            },
            "intervalTypeId": 2,
            "dateTypeId": 11,
            "startDate": sd_time,
            "endDate": ed_time
        }
        self.header['Content-Type'] = 'application/json'
        r = self.make_request('post', self.report_url, headers=self.header,
                              json=payload)
        if r is None:
            return ''
        if 'customerReportId' not in r.json():
            logging.warning('No customer report in response as follows: {}'
                            ''.format(r.json()))
            return ''
        report_id = r.json()['customerReportId']
        download_url = "{}{}".format(self.report_url, report_id)
        return download_url

    def filter_df_on_campaign(self, df):
        logging.info('Filtering dataframe on {}'.format(self.campaign_filter))
        df = df[df['Campaign Name'].fillna('0').str.contains(
            self.campaign_filter)].reset_index(drop=True)
        return df

    def get_data(self, sd=None, ed=None, fields=None):
        if not self.set_header():
            logging.warning('No access token returning blank df')
            return pd.DataFrame()
        sd, ed = self.get_data_default_check(sd, ed)
        sd, ed = self.format_dates(sd, ed)
        logging.info('Getting data from {} to {}'.format(sd, ed))
        download_url = self.request_report(sd, ed)
        if not download_url:
            logging.warning('No download url returning blank df')
            return pd.DataFrame()
        df = self.get_report(download_url)
        if df is None:
            return pd.DataFrame()
        logging.info('Data downloaded.')
        if self.campaign_filter and not df.empty:
            df = self.filter_df_on_campaign(df)
        logging.info('Returning df.')
        return df

    def get_advertisers(self):
        url = self.ad_manager_url + self.ad_ids_url
        r = requests.get(url, headers=self.header, timeout=utl.REQUEST_TIMEOUT)
        r = r.json()
        df = pd.DataFrame(data=r['response'])
        return df

    def check_advertiser_id(self, results, acc_col, success_msg, failure_msg):
        df = self.get_advertisers()
        if self.advertiser in df['id'].to_list():
            row = [acc_col, ' '.join([success_msg, str(self.advertiser)]),
                   True]
            results.append(row)
        else:
            msg = ('Advertiser ID NOT Found. '
                   'Double Check ID and Ensure Permissions were granted.')
            row = [acc_col, msg, False]
            results.append(row)
        return results

    def get_campaigns(self):
        url = self.ad_manager_url + self.campaigns_url
        params = {'accountId': self.advertiser,
                  'query': self.campaign_filter}
        r = requests.get(url, headers=self.header, params=params,
                         timeout=utl.REQUEST_TIMEOUT)
        r = r.json()
        df = pd.DataFrame(data=r['response'])
        return df

    def check_campaign_names(self, results, camp_col, success_msg, failure_msg):
        df = self.get_campaigns()
        if df.empty:
            msg = ('No campaigns under filter. '
                   'Double check filter and permissions.')
            row = [camp_col, msg, False]
            results.append(row)
        else:
            campaign_names = df['name'].to_list()
            msg = ' '.join(
                [success_msg, 'CAMPAIGNS INCLUDED IF DATA PAST START DATE:'])
            row = [camp_col, msg, True]
            results.append(row)
            for campaign in campaign_names:
                row = [camp_col, campaign, True]
                results.append(row)
        return results

    def test_connection(self, acc_col, camp_col, pre_col):
        success_msg = 'SUCCESS:'
        failure_msg = 'FAILURE:'
        if not self.set_header():
            msg = ' '.join([failure_msg, 'Could not get an access token. '
                            'Check the client ID and secret.'])
            return pd.DataFrame(data=[[acc_col, msg, False]],
                                columns=vmc.r_cols)
        results = self.check_advertiser_id(
            [], acc_col, success_msg, failure_msg)
        if False in results[0]:
            return pd.DataFrame(data=results, columns=vmc.r_cols)
        results = self.check_campaign_names(
            results, camp_col, success_msg, failure_msg)
        return pd.DataFrame(data=results, columns=vmc.r_cols)
