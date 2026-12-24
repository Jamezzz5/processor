import os
import io
import sys
import ast
import gzip
import pytz
import json
import time
import logging
import requests
import pandas as pd
import datetime as dt
import reporting.utils as utl
import reporting.gsapi as gsapi
import reporting.vmcolumns as vmc
import reporting.dictcolumns as dctc
from selenium.webdriver.common.by import By
from requests_oauthlib import OAuth1Session
from requests.exceptions import ConnectionError

def_fields = ['ENGAGEMENT', 'BILLING', 'VIDEO']
conv_fields = ['MOBILE_CONVERSION', 'WEB_CONVERSION']
user_field = 'USER_STATS'
conversion_field = 'CONVERSIONS'
configpath = utl.config_path

base_url = 'https://ads-api.twitter.com'
standard_base_url = 'https://api.twitter.com/1.1'
user_url = '/users/lookup.json?'
status_url = '/statuses/lookup.json?'
oauth_request_url = 'https://api.twitter.com/oauth/request_token'
oauth_authorize_url = 'https://api.twitter.com/oauth/authorize'
oauth_access_url = 'https://api.twitter.com/oauth/access_token'
reqdformat = '%Y-%m-%dT%H:%M:%SZ'

colspend = 'billed_charge_local_micro'
colcid = 'id'
coldate = 'Date'
colcname = 'name'

jsondata = 'data'
jsonparam = 'params'
jsonreq = 'request'
jsonmet = 'metrics'
jsonseg = 'segment'
jsonidd = 'id_data'
jsonst = 'start_time'
jsonet = 'end_time'
jsontz = 'timezone'

colnamedic = {'billed_charge_local_micro': 'Spend',
              'campaign': 'Campaign name',
              'impressions': 'Impressions',
              'clicks': 'Clicks',
              'url_clicks': 'Link clicks',
              'video_views_25': 'Video played 25%',
              'video_views_50': 'Video played 50%',
              'video_views_75': 'Video played 75%',
              'video_views_100': 'Video completions',
              'video_total_views': 'Video views'}
web_conversions = ['conversion_purchases', 'conversion_sign_ups',
                   'conversion_site_visits', 'conversion_downloads',
                   'conversion_custom']
mobile_conversions = ['mobile_conversion_spent_credits',
                      'mobile_conversion_installs',
                      'mobile_conversion_content_views',
                      'mobile_conversion_add_to_wishlists',
                      'mobile_conversion_checkouts_initiated',
                      'mobile_conversion_reservations',
                      'mobile_conversion_tutorials_completed',
                      'mobile_conversion_achievements_unlocked',
                      'mobile_conversion_searches',
                      'mobile_conversion_add_to_carts',
                      'mobile_conversion_payment_info_additions',
                      'mobile_conversion_re_engages',
                      'mobile_conversion_shares', 'mobile_conversion_rates',
                      'mobile_conversion_logins', 'mobile_conversion_updates',
                      'mobile_conversion_levels_achieved',
                      'mobile_conversion_invites',
                      'mobile_conversion_key_page_views',
                      'mobile_conversion_downloads',
                      'mobile_conversion_sign_ups',
                      'mobile_conversion_site_visits',
                      'mobile_conversion_purchases']

user_fields = ['id', 'name', 'screen_name', 'location', 'description',
               'followers_count', 'friends_count', 'listed_count',
               'favourites_count', 'verified', 'statuses_count',
               'withheld_in_countries']


class TwApi(object):
    api_field_options = (
        ('CONVERSIONS', 'Add the conversion metric groups'),
        utl.utc_option)
    default_config_file_name = 'twconfig.json'

    def __init__(self):
        self.df = pd.DataFrame()
        self.configfile = None
        self.config = None
        self.consumer_key = None
        self.consumer_secret = None
        self.access_token = None
        self.access_token_secret = None
        self.account_id = None
        self.config_list = []
        self.warn_config_list = []
        self.campaign_filter = None
        self.dates = None
        self.client = None
        self.cid_dict = None
        self.asid_dict = None
        self.adid_dict = None
        self.mcid_dict = None
        self.promoted_account_id_dict = None
        self.tweet_dict = None
        self.usernames = None
        self.utc_days = False
        self.async_requests = []
        self.v = 12
        self.pw_sheet_id = '18dt84mxha8fAVuhTxMaGcaMBHwf0_mhTS7q7XMadg2o'

    def reset_dicts(self):
        self.df = pd.DataFrame()
        self.dates = None
        self.client = None
        self.cid_dict = None
        self.asid_dict = None
        self.adid_dict = None
        self.promoted_account_id_dict = None
        self.tweet_dict = None
        self.async_requests = []

    def input_config(self, config):
        logging.info('Loading Twitter config file: {}.'.format(config))
        self.configfile = os.path.join(configpath, config)
        self.load_config()
        return self.check_config()

    def load_config(self):
        try:
            with open(self.configfile, 'r') as f:
                self.config = json.load(f)
        except IOError:
            logging.error('{} not found.  Aborting.'.format(self.configfile))
            sys.exit(0)
        self.consumer_key = self.config.get('CONSUMER_KEY')
        self.consumer_secret = self.config.get('CONSUMER_SECRET')
        self.access_token = self.config.get('ACCESS_TOKEN')
        self.access_token_secret = self.config.get('ACCESS_TOKEN_SECRET')
        self.account_id = self.config.get('ACCOUNT_ID')
        self.set_config_lists()
        if 'CAMPAIGN_FILTER' in self.config:
            self.campaign_filter = self.config['CAMPAIGN_FILTER']

    def set_config_lists(self):
        """Pair each checked value with its key so a blank one is named.

        Every request is signed with all four credentials.  ACCOUNT_ID
        only warns: a USER_STATS pull needs no account, and get_data
        returns no ad data without one rather than failing.
        """
        self.config_list = [('CONSUMER_KEY', self.consumer_key),
                            ('CONSUMER_SECRET', self.consumer_secret),
                            ('ACCESS_TOKEN', self.access_token),
                            ('ACCESS_TOKEN_SECRET',
                             self.access_token_secret)]
        self.warn_config_list = [('ACCOUNT_ID', self.account_id)]

    def check_config(self):
        utl.check_blank_config(
            self.warn_config_list, self.configfile, 'Twitter',
            'No ad data is pulled until it is filled in.')
        return utl.check_blank_config(
            self.config_list, self.configfile, 'Twitter')

    def load_config_dict(self, config):
        """Populate credentials from an in-memory dict, bypassing the
        config file load (used by the app-layer credential vault)."""
        self.config = config
        self.consumer_key = config.get('CONSUMER_KEY', '')
        self.consumer_secret = config.get('CONSUMER_SECRET', '')
        self.access_token = config.get('ACCESS_TOKEN', '')
        self.access_token_secret = config.get('ACCESS_TOKEN_SECRET', '')
        self.account_id = config.get('ACCOUNT_ID', '')
        self.campaign_filter = config.get('CAMPAIGN_FILTER', '')
        self.set_config_lists()

    def get_client(self):
        self.client = OAuth1Session(self.consumer_key, self.consumer_secret,
                                    self.access_token, self.access_token_secret)

    def get_request_token(self, callback_uri):
        """Start a browser-consent 3-legged OAuth1 flow.

        Returns ``(authorize_url, owner_key, owner_secret)``; the
        caller keeps the owner pair to pass to ``exchange_verifier``
        when the callback returns.
        """
        oauth = OAuth1Session(self.consumer_key,
                              client_secret=self.consumer_secret,
                              callback_uri=callback_uri)
        fetch_response = oauth.fetch_request_token(oauth_request_url)
        owner_key = fetch_response.get('oauth_token')
        owner_secret = fetch_response.get('oauth_token_secret')
        authorize_url = oauth.authorization_url(oauth_authorize_url)
        return authorize_url, owner_key, owner_secret

    def exchange_verifier(self, owner_key, owner_secret, verifier):
        """Trade an OAuth1 verifier for an access token dict.

        The returned dict carries ``oauth_token``,
        ``oauth_token_secret`` and ``screen_name``.
        """
        oauth = OAuth1Session(self.consumer_key,
                              client_secret=self.consumer_secret,
                              resource_owner_key=owner_key,
                              resource_owner_secret=owner_secret,
                              verifier=verifier)
        return oauth.fetch_access_token(oauth_access_url)

    def check_account_access(self, account_id, timeout=8):
        """True when the loaded token can read the given ads account."""
        if not account_id:
            return False
        client = OAuth1Session(self.consumer_key, self.consumer_secret,
                               self.access_token,
                               self.access_token_secret)
        url = '{}/{}/accounts/{}'.format(base_url, self.v, account_id)
        try:
            r = client.get(url, timeout=timeout)
        except requests.exceptions.RequestException:
            return False
        return r.status_code == 200

    def make_request(self, url, params=None, method='GET'):
        self.get_client()
        r = None
        for _ in range(5):
            if not params:
                params = {}
            try:
                r = self.client.request(method=method, url=url, params=params)
                if r:
                    break
            except ConnectionError as e:
                logging.warning('Connection error retrying. \n: {}'.format(e))
                time.sleep(5)
        if not r:
            logging.error('Could not get response.')
        return r

    def raw_request(self, url, resp_key=None, params=None, method='GET'):
        data = None
        for _ in range(5):
            retry = True
            r = self.make_request(url=url, params=params, method=method)
            try:
                data = r.json()
                retry = False
            except IOError:
                logging.warning('IOError.  Retrying in 5s.')
            except ValueError:
                logging.warning('ValueError.  Retrying in 5s.')
            if resp_key and resp_key not in data:
                logging.warning('{} not in response, retrying. '
                                ' {}'.format(resp_key, data))
                retry = True
            if retry:
                time.sleep(5)
            else:
                break
        if not data:
            logging.error('Request returned blank.')
        return data

    def get_id_dict(self, url, params, eid, name, parent, sd=None,
                    ad_name=None):
        data = self.raw_request(url, params=params)
        if sd:
            et = 'end_time'
            week_fmt = '%Y-%m-%dT%H:%M:%SZ'
            last_week_sd = sd - dt.timedelta(days=28)
            data['data'] = [
                x for x in data['data'] if
                (x[et] and dt.datetime.strptime(x[et], week_fmt) > last_week_sd)
                or not x[et]]
        if data and 'data' in data:
            if ad_name:
                id_dict = {x[eid]: {
                    'parent': x[parent],
                    'name': x[name],
                    'ad_name': x[ad_name],
                    'card_uri': x['card_uri'] if 'card_uri' in x else None
                } for x in data['data']}
            else:
                id_dict = {x[eid]: {'parent': x[parent], 'name': x[name]}
                           for x in data['data']}
        else:
            logging.warning('Data not in response: {}'.format(data))
            id_dict = {}
        if data:
            id_dict = self.page_through_ids(data, id_dict, url, eid, name,
                                            parent, sd, params)
        return id_dict

    def get_user_stats(self, usernames):
        url = standard_base_url + user_url
        data = self.raw_request(url, params={'screen_name': usernames})
        logging.info('Getting user data for {}'.format(usernames))
        if 'errors' in data:
            logging.warning('Error in response: {}'.format(data))
            return pd.DataFrame()
        users_df = pd.DataFrame(data)
        users_df = users_df[user_fields]
        return users_df

    def get_ids(self, entity, eid, name, parent, sd=None, parent_filter=None,
                ad_name=None):
        original_parent_filter = parent_filter
        url, params = self.create_base_url(entity)
        if parent_filter:
            original_params = params.copy()
            params = []
            parent_filter = [list(parent_filter)[x:x + 200]
                             for x in range(0, len(parent_filter), 200)]
            for pf in parent_filter:
                param = original_params.copy()
                param['{}s'.format(parent)] = ','.join(pf)
                params.append(param)
        else:
            params = [params]
        id_dict = {}
        for param in params:
            new_id_dict = self.get_id_dict(url=url, params=param, eid=eid,
                                           name=name, parent=parent, sd=sd,
                                           ad_name=ad_name)
            id_dict.update(new_id_dict)
        if self.campaign_filter and entity == 'campaigns':
            id_dict = {k: v for k, v in id_dict.items()
                       if self.campaign_filter in v['name']}
        if sd and not id_dict:
            logging.warning('No {} with start date {}, '
                            'attempting without start date.'.format(entity, sd))
            id_dict = self.get_ids(entity=entity, eid=eid, name=name,
                                   parent=parent, sd=None,
                                   parent_filter=original_parent_filter,
                                   ad_name=ad_name)
        return id_dict

    def page_through_ids(self, data, id_dict, first_url, eid, name, parent,
                         sd, params):
        if 'next_cursor' in data and data['next_cursor']:
            params['cursor'] = data['next_cursor']
            data = self.raw_request(first_url, params=params)
            for x in data['data']:
                if sd:
                    if (x['end_time'] and dt.datetime.strptime(
                            x['end_time'], '%Y-%m-%dT%H:%M:%SZ') > sd):
                        id_dict[x[eid]] = {'parent': x[parent],
                                           'name': x[name]}
                else:
                    id_dict[x[eid]] = {'parent': x[parent], 'name': x[name]}
            id_dict = self.page_through_ids(data, id_dict, first_url,
                                            eid, name, parent, sd, params)
        return id_dict

    def get_all_id_dicts(self, sd):
        self.cid_dict = self.get_ids(entity='campaigns', eid='id', name='name',
                                     parent='funding_instrument_id')
        self.asid_dict = self.get_ids(entity='line_items', eid='id',
                                      name='name', parent='campaign_id', sd=sd,
                                      parent_filter=self.cid_dict.keys())
        self.adid_dict = self.get_ids('promoted_tweets', 'id',
                                      'tweet_id', 'line_item_id',
                                      parent_filter=self.asid_dict.keys())
        self.mcid_dict = self.get_ids(entity='media_creatives', eid='id',
                                      name='account_media_id',
                                      parent='line_item_id',
                                      parent_filter=self.asid_dict.keys())
        self.promoted_account_id_dict = self.get_ids(
            entity='promoted_accounts', eid='id', name='id',
            parent='line_item_id', parent_filter=self.asid_dict.keys())
        self.tweet_dict = self.get_ids('tweets', 'id',
                                       'full_text', 'id', ad_name='name')

    def get_data_default_check(self, sd, ed, fields):
        request_fields = def_fields
        if sd is None:
            sd = dt.datetime.today() - dt.timedelta(days=1)
        if ed is None:
            ed = dt.datetime.today() - dt.timedelta(days=1)
        self.utc_days = utl.in_utc(fields)
        if fields is None:
            return sd, ed, request_fields
        for field in fields:
            if field == conversion_field:
                request_fields = def_fields + conv_fields
            elif user_field in field:
                split_field = field.split(':')
                if len(split_field) > 1:
                    self.usernames = split_field[1]
        return sd, ed, request_fields

    def create_stats_url(self, fields=None, ids=None, sd=None, ed=None,
                         entity='PROMOTED_TWEET', placement='ALL_ON_TWITTER',
                         async_request=False):
        params = {}
        if fields:
            params = {'entity_ids': ','.join(ids),
                      'entity': entity,
                      'granularity': 'HOUR' if self.utc_days else 'DAY',
                      'start_time': sd,
                      'end_time': ed,
                      'metric_groups': ','.join(fields),
                      'placement': placement}
        if async_request:
            job_url = '/jobs/'
        else:
            job_url = '/'
        act_url = '/{}/stats{}accounts/{}'.format(
            self.v, job_url, self.account_id)
        url = base_url + act_url
        return url, params

    def create_base_url(self, entity=None):
        act_url = '/{}/accounts/{}'.format(self.v, self.account_id)
        url = base_url + act_url
        params = {}
        if entity:
            url += '/{}'.format(entity)
            params['with_deleted'] = 'true'
            if entity != 'cards':
                params['count'] = '1000'
            if entity == 'tweets':
                params['tweet_type'] = 'PUBLISHED'
                params['timeline_type'] = 'ALL'
        return url, params

    def get_data(self, sd=None, ed=None, fields=None, async_request=True):
        self.reset_dicts()
        sd, ed, fields = self.get_data_default_check(sd, ed, fields)
        sd, ed = self.get_date_info(sd, ed)
        if self.usernames:
            self.df = self.get_user_stats(usernames=self.usernames)
            self.df[coldate] = dt.date.today()
            return self.df
        if not self.account_id:
            return self.df
        self.df = self.get_df_for_all_dates(sd, ed, fields,
                                            async_request=async_request)
        if async_request:
            self.get_df_for_all_async_requests()
        if not self.df.empty:
            self.df = self.add_parents(self.df)
            self.df = self.rename_cols()
            self.df = self.df.drop_duplicates()
        return self.df

    def get_df_for_all_dates(self, sd, ed, fields, async_request=False):
        full_date_list = self.list_dates(sd, ed)
        timezone = self.get_account_timezone()
        if not timezone:
            timezone = self.find_account()
            if not timezone:
                return pd.DataFrame()
        if self.utc_days:
            timezone = 'UTC'
        self.get_all_id_dicts(sd)
        for entity in [('PROMOTED_TWEET', self.adid_dict),
                       ('PROMOTED_ACCOUNT', self.promoted_account_id_dict),
                       ('MEDIA_CREATIVE', self.mcid_dict)]:
            entity_name = entity[0]
            entity_dict = entity[1]
            ids_lists = [list(entity_dict.keys())[i:i + 20] for i
                         in range(0, len(entity_dict.keys()), 20)]
            self.loop_through_dates_for_df(
                full_date_list=full_date_list, timezone=timezone,
                ids_lists=ids_lists, fields=fields, entity=entity_name,
                async_request=async_request)
        return self.df

    def loop_through_dates_for_df(self, full_date_list, timezone, ids_lists,
                                  fields, entity, async_request=False):
        for date in full_date_list:
            sd = self.date_format(date, timezone)
            ed = self.date_format(date + dt.timedelta(days=1), timezone)
            logging.info('Getting Twitter data from '
                         '{} until {} for {}'.format(sd, ed, entity))
            possible_placements = ['ALL_ON_TWITTER']
            if entity == 'PROMOTED_TWEET':
                possible_placements += ['PUBLISHER_NETWORK']
            for place in possible_placements:
                df = self.get_df_for_date(ids_lists, fields, sd, ed,
                                          date, place, entity=entity,
                                          async_request=async_request)
                if not async_request:
                    df = self.clean_df(df)
                    self.df = pd.concat(
                        [self.df, df], sort=True).reset_index(drop=True)
        return self.df

    def get_df_for_date_synchronous(self, ids, fields, sd, ed, date,
                                    place, entity, df):
        url, params = self.create_stats_url(fields, ids, sd, ed,
                                            entity=entity, placement=place)
        data = self.raw_request(url, resp_key=jsondata, params=params)
        df = self.convert_response_to_df(data=data, date=date, df=df)
        return df

    def convert_response_to_df(self, data, date, df):
        self.dates = self.get_dates(date)
        id_df = pd.json_normalize(data[jsondata], [jsonidd], [colcid])
        col_names = {x: x.replace('metrics.', '') for x in id_df.columns}
        id_df = id_df.rename(columns=col_names)
        for col in mobile_conversions + web_conversions:
            if col in id_df.columns:
                col_df = id_df[col].apply(pd.Series)
                col_df.columns = ['{} - {}'.format(col, col_1)
                                  for col_1 in col_df.columns]
                id_df = pd.concat([id_df, col_df], axis=1)
        df = pd.concat([df, id_df], sort=True)
        return df

    def make_request_for_date_asynchronous(self, ids, fields, sd, ed,
                                           date, place, entity,
                                           times_requested=1):
        twitter_request = TwitterAsyncRequests(
            ids, fields, sd, ed, date, place, entity,
            times_requested=times_requested)
        url, params = self.create_stats_url(
            fields, ids, sd, ed, entity=entity, placement=place,
            async_request=True)
        for _ in range(5):
            data = self.raw_request(url, params=params, method='POST')
            if (data and 'data' in data and isinstance(data['data'], dict)
                    and 'id' in data['data']):
                twitter_request.data = data
                self.async_requests.append(twitter_request)
                break
            else:
                logging.warning('Response was incorrect: {}'.format(data))
                time.sleep(5)

    def get_df_for_date(self, ids_lists, fields, sd, ed, date, place,
                        entity='PROMOTED_TWEET', async_request=False):
        df = pd.DataFrame()
        for ids in ids_lists:
            if async_request:
                self.make_request_for_date_asynchronous(
                    ids, fields, sd, ed, date, place, entity)
            else:
                df = self.get_df_for_date_synchronous(
                    ids, fields, sd, ed, date, place, entity, df)
        return df

    def get_df_for_all_async_requests(self):
        for _ in range(1000):
            async_requests = [x for x in self.async_requests if not x.completed]
            if async_requests:
                time.sleep(10)
                logging.info('{} jobs have not yet been completed.'.format(
                    len(async_requests)))
                async_requests = async_requests.copy()
                self.df = self.check_all_async_request_ids(
                    async_requests=async_requests)
            else:
                logging.info('All jobs completed returning df.')
                return True
        return False

    def check_all_async_request_ids(self, async_requests=None):
        url, params = self.create_stats_url(async_request=True)
        params['count'] = 1000
        async_requests = [async_requests[x:x + 200]
                          for x in range(0, len(async_requests), 200)]
        for idx, async_request in enumerate(async_requests):
            job_id = [x.data['data']['id'] for x in async_request]
            logging.info('Checking job batch {} of {}'.format(
                idx + 1, len(async_requests)))
            params['job_ids'] = ','.join('{}'.format(x) for x in job_id)
            data = self.raw_request(url=url, params=params, method='GET')
            if not data:
                logging.warning('Data returned None, retrying.')
                continue
            if 'next_cursor' in data and data['next_cursor']:
                logging.error('Cursor without pagination')
            for d in data['data']:
                current_request = [x for x in self.async_requests
                                   if x.data['data']['id'] == d['id']][0]
                needs_reset = current_request.check_for_reset()
                if d['status'] == 'SUCCESS':
                    self.get_df_from_completed_job(d)
                elif d['status'] == 'FAILED' or needs_reset:
                    logging.warning(
                        'Job #{} has been attempted {} times and will be '
                        'requested again.  Status: {}'.format(
                            d['id'], current_request.attempts_processing,
                            d['status']))
                    self.make_request_for_date_asynchronous(
                        current_request.ids, current_request.fields,
                        current_request.sd, current_request.ed,
                        current_request.date, current_request.place,
                        current_request.entity,
                        current_request.times_requested + 1)
                    self.async_requests = [x for x in self.async_requests
                                           if x.data['data']['id'] != d['id']]
        return self.df

    def get_df_from_completed_job(self, d):
        df = pd.DataFrame()
        cur_job = [x for x in self.async_requests
                   if x.data['data']['id'] == d['id']][0]
        logging.debug('Job {} completed adding to df'.format(d['id']))
        data_dl_url = (f'https://ads-api.x.com/12/accounts/{self.account_id}'
                       f'/ad-export/api/v1/exports/{d['id']}/download')
        try:
            r = requests.get(data_dl_url, auth=self.client.auth,
                             timeout=utl.REQUEST_TIMEOUT)
        except requests.exceptions.SSLError as e:
            logging.warning('SSL error with job: {} Retrying.'
                            'Error: {}'.format(d['id'], e))
            return False
        if r.status_code in [429, 503, 504]:
            logging.warning('{} code with job: {} Retrying.'.format(
                r.status_code, d['id']))
            return False
        try:
            zip_obj = gzip.GzipFile(
                fileobj=io.BytesIO(r.content), mode='rb')
            response_data = json.loads(zip_obj.read())
        except (gzip.BadGzipFile, EOFError, ValueError) as e:
            logging.warning('Malformed response with job: {} Retrying.'
                            'Error: {}'.format(d['id'], e))
            return False
        df = self.convert_response_to_df(
            data=response_data, date=cur_job.date, df=df)
        df = self.clean_df(df)
        spend = pd.to_numeric(
            df.get('billed_charge_local_micro'), errors='coerce').fillna(0)
        imp = pd.to_numeric(
            df.get('impressions'), errors='coerce').fillna(0)
        has_imp_no_spend = ((imp > 0) & (spend <= 0)).any()
        if has_imp_no_spend:
            if cur_job.times_requested > 20:
                logging.warning(f'Imps with no spend persisted after '
                                f'20 attempts for job {d["id"]}.'
                                ' Accepting data as-is.')
            else:
                msg = f'Imps no spend, re-requesting job id {d['id']}'
                logging.warning(msg)
                self.make_request_for_date_asynchronous(
                    cur_job.ids, cur_job.fields,
                    cur_job.sd, cur_job.ed,
                    cur_job.date, cur_job.place,
                    cur_job.entity,
                    times_requested=cur_job.times_requested + 1
                )
                self.async_requests = [x for x in self.async_requests
                                       if x.data['data']['id'] != d['id']]
                return False
        self.df = pd.concat(
            [self.df, df], sort=True).reset_index(drop=True)
        cur_job.completed = True
        return True

    @staticmethod
    def get_date_info(sd, ed):
        ed = ed + dt.timedelta(days=1)
        if sd > ed:
            logging.warning('Start date greater than end date.  '
                            'Start date was set to end date.')
            sd = ed - dt.timedelta(days=1)
        return sd, ed

    def find_account(self):
        """
        Loops all available config files and attempts to determine if
        account matches if correct by calling get_account_timezone.

        :returns: account timezone if available False if failed
        """
        logging.warning('Incorrect account trying all config files.')
        config_dir = os.path.join(utl.config_path, 'twitter_api_cred')
        config_files = [x for x in os.listdir(config_dir)
                        if x.endswith('.json')]
        current_account = self.account_id
        current_campaign = self.campaign_filter
        old_config = self.configfile
        for config_file in config_files:
            self.configfile = os.path.join(config_dir, config_file)
            logging.info('Attempting file {}'.format(self.configfile))
            self.load_config()
            self.account_id = current_account
            self.campaign_filter = current_campaign
            timezone = self.get_account_timezone()
            if timezone:
                self.config['ACCOUNT_ID'] = self.account_id
                self.config['CAMPAIGN_FILTER'] = self.campaign_filter
                with open(old_config, 'w') as f:
                    json.dump(self.config, f)
                return timezone
        self.authenticate_accounts()
        timezone = self.get_account_timezone()
        if timezone:
            return timezone
        return False

    def get_passwords_df(self):
        df = gsapi.GsApi().get_simple_df(sheet_id=self.pw_sheet_id)
        df.columns = df.iloc[0]
        df = df[1:].reset_index(drop=True)
        df = df.iloc[:, [0, 1, 4, 5]]
        df.columns = df.iloc[0]
        df.columns.values[0] = 'Client'
        df.columns.values[1] = 'Campaign'
        df = df.dropna(how='all')
        return df

    @staticmethod
    def get_client_name():
        const_config = str(dctc.filename_con_config)
        const_config = os.path.join(utl.config_path, const_config)
        df = pd.read_csv(const_config)
        client_name = (
            df.loc[df[dctc.DICT_COL_NAME] == dctc.CLI, dctc.DICT_COL_VALUE].
            values[0])
        client_name = client_name.lower()
        client_name = client_name.replace(' ', '')
        return client_name

    def find_password(self):
        df = self.get_passwords_df()
        client_name = self.get_client_name()
        df['Client'] = df['Client'].astype(str).str.lower()
        df['Client'] = df['Client'].astype(str).str.replace(' ', '')
        client_match = df.loc[df['Client'] == client_name]
        password_df = client_match[['Username', 'Password']]
        return password_df

    def authenticate_accounts(self):
        """
        Finds username and password for client in Constant Dictionary.
        Currently, will break out once first password is found and authenticated
        """
        df = self.find_password()
        df.replace('', pd.NA, inplace=True)
        df = df.dropna()
        for index, row in df.iterrows():
            username = row['Username']
            password = row['Password']
            self.configfile = self.authenticate_account(username, password)
            break
        return self.configfile

    def authenticate_account(self, username, password):
        """
        authenticates new Twitter/X accounts that are not in the base processor,
        sets current config file with new values
        """
        if not username or not password:
            return self.configfile
        sw = utl.SeleniumWrapper(headless=True)
        try:
            browser = sw.browser
            tw_url = 'https://x.com/i/flow/login'
            sw.go_to_url(tw_url)
            user_xpath = (
                '//label[normalize-space(.)="Phone, email, or username"]')
            next_button_xpath = '//button[normalize-space(.)="Next"]'
            password_xpath = '//label[normalize-space(.)="Password"]'
            login_xpath = '//button[normalize-space(.)="Log in"]'
            sw.wait_for_elem_load(user_xpath, selector=By.XPATH)
            sw.click_on_xpath(user_xpath)
            elem = browser.find_element(By.XPATH, user_xpath)
            elem.send_keys(username)
            sw.click_on_xpath(next_button_xpath)
            sw.click_on_xpath(password_xpath)
            elem = browser.find_element(By.XPATH, password_xpath)
            elem.send_keys(password)
            sw.click_on_xpath(login_xpath)
            url = "https://api.twitter.com/oauth/request_token"
            oauth = OAuth1Session(client_key=self.consumer_key,
                                  client_secret=self.consumer_secret)
            fetch_response = oauth.fetch_request_token(url)
            token = fetch_response.get('oauth_token')
            url = ('https://api.twitter.com/oauth/authorize?'
                   'oauth_token={}'.format(token))
            sw.go_to_url(url)
            sw.xpath_from_id_and_click(elem_id='allow')
            lqa_url = sw.browser.current_url
            oauth_verifier = lqa_url.split("oauth_verifier=", 1)[1]
            access_token_url = (
                'https://api.twitter.com/oauth/access_token?'
                'oauth_consumer_key={}&oauth_token={}'
                '&oauth_verifier={}'.format(
                    self.consumer_key, token, oauth_verifier))
            token_request = requests.get(access_token_url,
                                         timeout=utl.REQUEST_TIMEOUT)
            strings = token_request.text.split('&')
            new_token = strings[0].split('=')[1]
            new_secret = strings[1].split('=')[1]
            self.config['ACCESS_TOKEN'] = new_token
            self.config['ACCESS_TOKEN_SECRET'] = new_secret
            with open(self.configfile, 'w') as f:
                json.dump(self.config, f)
        except Exception as e:
            logging.warning('Could not authenticate account, '
                            'returning current config: {}'.format(e))
        finally:
            sw.quit()
        return self.configfile

    def get_account_timezone(self):
        url, params = self.create_base_url()
        data = self.raw_request(url, params=params)
        if jsondata not in data:
            logging.warning('Data not in response : {}'.format(data))
            return False
        return data[jsondata][jsontz]

    @staticmethod
    def date_format(date, timezone):
        date = pytz.timezone(timezone).localize(date)
        date = date.astimezone(pytz.UTC)
        date = date.replace(tzinfo=None).isoformat() + 'Z'
        return date

    def add_parents(self, df):
        ad_maps = [('PROMOTED ACCOUNT', self.promoted_account_id_dict),
                   ('MEDIA CREATIVE', self.mcid_dict)]
        for entity in ad_maps:
            for id_key in entity[1]:
                current_dict = entity[1][id_key]
                current_dict['name'] = entity[0]
                self.adid_dict[current_dict['parent']] = current_dict
                self.adid_dict[id_key] = current_dict
        parent_maps = [[self.adid_dict, 'tweetid'],
                       [self.asid_dict, 'adset'], [self.cid_dict, 'campaign']]
        for parent in parent_maps:
            df = self.replace_with_parent(df, parent, 'id')
        df = df.dropna(how='all', subset=['impressions', 'clicks',
                                          'billed_charge_local_micro'])
        df = self.add_tweets(df)
        df = self.add_cards(df)
        return df

    def add_tweets(self, df):
        ad_name_dict = {str(x): self.tweet_dict[x]['ad_name']
                        for x in self.tweet_dict
                        if 'ad_name' in self.tweet_dict[x]}
        df['ad_name'] = df['tweetid'].astype(str)
        df['ad_name'] = df['ad_name'].replace(ad_name_dict)
        df['ad_name'] = df['ad_name'].fillna('Untitled ad')
        tweet_ids = df['tweetid'].unique()
        id_dict = {}
        for tweet_id in tweet_ids:
            if tweet_id in ['PROMOTED ACCOUNT', 'MEDIA CREATIVE']:
                continue
            if int(tweet_id) in self.tweet_dict:
                cur_tweet = self.tweet_dict[int(tweet_id)]
                if 'card_uri' in cur_tweet and 'name' in cur_tweet:
                    new_dict = {'name': cur_tweet['name'],
                                'Card name': cur_tweet['card_uri']}
                    id_dict[str(tweet_id)] = new_dict
        id_dict['PROMOTED ACCOUNT'] = {'name': 'PROMOTED ACCOUNT'}
        id_dict['MEDIA CREATIVE'] = {'name': 'MEDIA CREATIVE'}
        df = self.replace_with_parent(df, [id_dict, 'Tweet Text'], 'tweetid')
        return df

    def add_cards(self, df):
        card_col = 'Card name'
        if card_col not in df.columns:
            logging.warning('{} not in df.'.format(card_col))
            return df
        card_uris = df[card_col].unique()
        card_uris = [x for x in card_uris if x is not None and str(x) != 'nan'
                     and x[:4] == 'card']
        card_uris = [card_uris[x:x + 100]
                     for x in range(0, len(card_uris), 100)]
        uri_dict = {}
        for uri in card_uris:
            url, params = self.create_base_url('cards')
            urls = [url + '/all', url]
            for u in urls:
                params['card_uris'] = ','.join(uri)
                d = self.raw_request(u, params=params)
                if 'data' not in d:
                    logging.warning('Card not found got response: {}'.format(d))
                    uri_dict[uri] = 'No Card Name'
                else:
                    for x in d['data']:
                        uri_dict[x['card_uri']] = x['name']
        df[card_col] = df[card_col].map(uri_dict)
        return df

    @staticmethod
    def replace_with_parent(df, parent, id_col):
        df[id_col] = df[id_col].map(parent[0])
        df = df.join(df[id_col].apply(pd.Series))
        df = utl.col_removal(df, 'API_Twitter', [0, id_col], warn=False)
        df = df.rename(columns={'name': parent[1], 'parent': id_col})
        return df

    def clean_df(self, df):
        if df.empty:
            return df
        for col in mobile_conversions + web_conversions:
            if col in df.columns:
                df = utl.col_removal(df, 'API_Twitter', [col], warn=False)
        df = utl.col_removal(df, '', [jsonmet, jsonseg], warn=False)
        df = df.set_index(colcid)
        ndf = pd.DataFrame(columns=[coldate, colcid])
        ndf = utl.data_to_type(ndf, str_col=[colcid], int_col=[coldate])
        for col in df.columns:
            tdf = df[col].apply(self.day_value).apply(pd.Series)
            tdf = tdf.unstack().reset_index()
            tdf = tdf.rename(columns={0: col, 'level_0': coldate})
            tdf = utl.data_to_type(tdf, str_col=[colcid], int_col=[coldate])
            ndf = pd.merge(ndf, tdf, on=[coldate, colcid], how='outer')
        df = ndf.copy()
        df[colspend] /= 1000000
        df[coldate] = df[coldate].map(self.dates).fillna(df[coldate])
        return df

    def day_value(self, x):
        """One day's figure from a metric's list.  X answers a day only at
        midnight in the account's own time zone, so a UTC day is asked for
        by the hour and its hours are added up here."""
        value = self.clean_data(x)
        if self.utc_days and isinstance(value, tuple):
            return sum(hour or 0 for hour in value)
        return value

    @staticmethod
    def clean_data(x):
        if str(x) == str('nan'):
            return 0
        x = str(x).strip('[]')
        return ast.literal_eval(x)

    def get_dates(self, date):
        dates = self.list_dates(date, date + dt.timedelta(days=1))
        dates = {k: v for k, v in enumerate(dates)}
        return dates

    @staticmethod
    def list_dates(sd, ed):
        dates = []
        while sd <= ed:
            dates.append(sd)
            sd = sd + dt.timedelta(days=1)
        return dates

    def rename_cols(self):
        self.df = self.df.rename(columns=colnamedic)
        return self.df

    def check_account_id(self, results, acc_col, success_msg, failure_msg):
        if self.check_account_access(self.account_id):
            row = [acc_col, ' '.join([success_msg, str(self.account_id)]),
                   True]
        else:
            msg = ('Account ID NOT Found. Double Check the credentials and '
                   'Account ID and Ensure Permissions were granted.')
            row = [acc_col, ' '.join([failure_msg, msg]), False]
        results.append(row)
        return results

    def check_campaign_ids(self, results, camp_col, success_msg, failure_msg):
        self.cid_dict = self.get_ids(entity='campaigns', eid='id', name='name',
                                     parent='funding_instrument_id')
        if self.cid_dict:
            names = [x['name'] for x in self.cid_dict.values()]
            row = [camp_col, ' '.join([success_msg, ', '.join(names)]), True]
        else:
            msg = 'No campaigns in the account under filter:'
            row = [camp_col, ' '.join([failure_msg, msg,
                                       str(self.campaign_filter)]), False]
        results.append(row)
        return results

    def test_connection(self, acc_col, camp_col, acc_pre):
        success_msg = 'SUCCESS:'
        failure_msg = 'FAILURE:'
        results = self.check_account_id([], acc_col, success_msg, failure_msg)
        if False in results[0]:
            return pd.DataFrame(data=results, columns=vmc.r_cols)
        results = self.check_campaign_ids(
            results, camp_col, success_msg, failure_msg)
        return pd.DataFrame(data=results, columns=vmc.r_cols)


class TwitterAsyncRequests(object):
    def __init__(self, ids, fields, sd, ed, date, place, entity, data=None,
                 times_requested=1):
        self.ids = ids
        self.fields = fields
        self.sd = sd
        self.ed = ed
        self.date = date
        self.place = place
        self.entity = entity
        self.data = data
        self.completed = False
        self.times_requested = times_requested
        self.attempts_processing = 0

    def check_for_reset(self):
        self.attempts_processing += 1
        if self.attempts_processing > 20 * self.times_requested:
            return True
        else:
            return False
