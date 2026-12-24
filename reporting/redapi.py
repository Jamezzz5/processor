import os
import pytz
import time
import json
import logging
import operator
import calendar
import itertools
import requests
from urllib.parse import urlencode
from requests.auth import HTTPBasicAuth
import pandas as pd
import datetime as dt
import selenium.common.exceptions
import reporting.utils as utl
import selenium.common.exceptions as ex
import reporting.vmcolumns as vmc
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys


class RedApi(object):
    config_path = utl.config_path
    default_config_file_name = 'redapi.json'
    base_url = 'https://ads.reddit.com'
    temp_path = 'tmp'
    base_metric = '//*[@id="metrics.'
    video_metrics = [
        'videoViewableImpressions', 'videoFullyViewableImpressions',
        'videoPlaysWithSound', 'videoPlaysExpanded', 'videoWatches25',
        'videoWatches50', 'videoWatches75', 'videoWatches95', 'videoWatches100',
        'videoWatches3Secs', 'videoWatches10Secs']
    username_str = 'username'
    password_str = 'password'
    campaign_filter_str = 'campaign_filter'
    code_str = 'code'
    client_id_str = 'client_id'
    client_secret_str = 'client_secret'
    redirect_uri_str = 'redirect_uri'
    refresh_token_str = 'refresh_token'
    access_token_str = 'access_token'
    base_reddit_url = 'https://www.reddit.com/api/v1'
    access_token_url = '{}/access_token'.format(base_reddit_url)
    auth_url = '{}/authorize'.format(base_reddit_url)
    revoke_url = '{}/revoke_token'.format(base_reddit_url)
    identity_url = 'https://oauth.reddit.com/api/v1/me'
    default_scope = 'adsread,adsconversions,history,adsedit,read'
    version = '3'
    base_api_url = 'https://ads-api.reddit.com/api/v{}/'.format(version)
    business_url = '{}me/businesses'.format(base_api_url)
    account_prefix = 'a2_'
    list_page_size = 100
    max_list_pages = 100
    spend_col = 'spend'
    cols = {
        'clicks': 'Clicks',
        'date': 'Date',
        'impressions': 'Impressions',
        'spend': 'Amount Spent (USD)',
        'video_started': 'Video Starts',
        'video_viewable_impressions': 'Video Views',
        'video_watched_100_percent': 'Watches at 100%',
        'video_watched_25_percent': 'Watches at 25%',
        'video_watched_50_percent': 'Watches at 50%',
        'video_watched_75_percent': 'Watches at 75%',
        'ad': 'Ad Name',
        'ad_group': 'Ad Group Name',
        'campaign': 'Campaign Name'
    }
    campaign_col = cols['campaign']
    password_symbols = set('!@#$%^&*()={}[]<>?~`"\\;,')
    date_col = 'date'
    no_reach_field = utl.no_reach_field
    vendor_name = 'Reddit'
    api_warn_effect = ('The card is still pulled, but Reddit may refuse '
                       'the sign-in without it.')
    browser_warn_effect = ('The card is still pulled, but the browser '
                           'sign-in fails without it.')
    reused_token_effect = ('The card is still pulled, with the sign-in an '
                           'earlier Reddit card in this run used.')
    api_field_options = (
        (no_reach_field,
         'Skip the whole range campaign and ad group reach and the daily '
         'account reach'),
        utl.utc_option)
    daily_breakdowns = ['AD_ID', 'DATE']
    daily_fields = [
        'IMPRESSIONS', 'CLICKS', 'SPEND', 'VIDEO_STARTED',
        'VIDEO_WATCHED_25_PERCENT', 'VIDEO_WATCHED_50_PERCENT',
        'VIDEO_WATCHED_75_PERCENT', 'VIDEO_WATCHED_100_PERCENT',
        'VIDEO_WATCHED_3_SECONDS', 'VIDEO_WATCHED_5_SECONDS',
        'VIDEO_WATCHED_10_SECONDS',
        'VIDEO_VIEW_RATE', 'VIDEO_VIEWABLE_IMPRESSIONS',
        'VIDEO_PLAYS_EXPANDED', 'CONVERSION_PAGE_VISIT_CLICKS',
        'CONVERSION_PAGE_VISIT_ECPA', 'CONVERSION_PAGE_VISIT_VIEWS',
        'CONVERSION_VIEW_CONTENT_CLICKS', 'CONVERSION_VIEW_CONTENT_ECPA',
        'CONVERSION_VIEW_CONTENT_VIEWS']
    source_suffixes = {'WEBSITE': '', 'APP': '_app',
                       'PHYSICAL_STORE': '_offline', 'OTHER': '_other'}
    action_sources = list(source_suffixes)
    website_sources = ['WEBSITE']
    value_fields = ['CONVERSION_PURCHASE_TOTAL_VALUE',
                    'CONVERSION_SIGNUP_TOTAL_VALUE']
    conversion_fields = [
        'CONVERSION_PURCHASE_CLICKS', 'CONVERSION_PURCHASE_VIEWS',
        'CONVERSION_SIGN_UP_CLICKS', 'CONVERSION_SIGN_UP_VIEWS'
    ] + value_fields
    custom_event_slots = 20
    custom_event_field = 'CONVERSION_CUSTOM_EVENT_{}_{}'
    custom_event_col = 'conversion_custom_{}_{}'
    value_metric = 'TOTAL_VALUE'
    custom_event_metrics = ['CLICKS', 'VIEWS', value_metric]
    value_divisor = 100
    reach_metrics = {'reach': 'Reach', 'frequency': 'Frequency'}
    reach_reports = [
        {'breakdown': 'CAMPAIGN_ID', 'id_col': 'campaign_id',
         'suffix': utl.reach_suffix('campaign')},
        {'breakdown': 'AD_GROUP_ID', 'id_col': 'ad_group_id',
         'suffix': utl.reach_suffix('ad_group')},
        {'breakdown': 'DATE', 'id_col': '',
         'suffix': utl.reach_suffix(utl.platform_report_level, daily=True)}]

    def __init__(self, headless=True):
        self.headless = headless
        self.sw = None
        self.browser = None
        self.config_file = None
        self.username = None
        self.password = None
        self.campaign_filter = None
        self.account = None
        self.config_list = None
        self.warn_config_list = None
        self.token_config_list = None
        self.config = None
        self.key_list = [self.username_str, self.password_str]
        self.aborted = False
        self.api = True
        self.code = None
        self.client_id = None
        self.client_secret = None
        self.redirect_uri = None
        self.access_token = None
        self.refresh_token = None
        self.time_zone_id = 'America/Los_Angeles'
        self.headers = {}

    def input_config(self, config):
        logging.info('Loading Reddit config file: {}.'.format(config))
        self.config_file = os.path.join(self.config_path, config)
        self.load_config()
        if self.aborted:
            return True
        return self.check_config()

    def load_config(self):
        with open(self.config_file, 'r') as f:
            self.config = json.load(f)
        self.username = self.config.get(self.username_str)
        self.password = self.config.get(self.password_str)
        self.code = self.config.get(self.code)
        self.client_id = self.config.get(self.client_id_str)
        self.client_secret = self.config.get(self.client_secret_str)
        self.redirect_uri = self.config.get(self.redirect_uri_str)
        self.code = self.config.get(self.code_str)
        self.access_token = self.config.get(self.access_token_str)
        self.refresh_token = self.config.get(self.refresh_token_str)
        self.resolve_campaign_filter()
        self.set_config_lists()

    def load_config_dict(self, config):
        """Populate credentials from an in-memory dict, bypassing the
        config file load (used by the app-layer credential vault)."""
        self.config = config
        self.username = config.get(self.username_str)
        self.password = config.get(self.password_str)
        self.code = config.get(self.code_str)
        self.client_id = config.get(self.client_id_str)
        self.client_secret = config.get(self.client_secret_str)
        self.redirect_uri = config.get(self.redirect_uri_str)
        self.access_token = config.get(self.access_token_str)
        self.refresh_token = config.get(self.refresh_token_str)
        self.resolve_campaign_filter()
        self.set_config_lists()

    def set_config_lists(self):
        """
        Pairs the keys the card cannot be pulled without, and the ones it
        pulls worse without, with their values for the card's mode.

        The api pull finds the account by the username and signs in with
        the client keys and refresh token, raising mid-run without one.
        The browser pull signs in with the username and password.  The
        password otherwise holds the campaign filter, so blank is normal
        in api mode and never reported.

        One instance pulls every Reddit card in a run and only asks for a
        token while it holds none, so once an earlier card has signed in
        the token keys are only warned on: the pull still works.
        """
        self.config_list = [(self.username_str, self.username)]
        self.token_config_list = []
        if not self.api:
            self.warn_config_list = [(self.password_str, self.password)]
            return
        token_keys = [
            (self.client_id_str, self.client_id),
            (self.client_secret_str, self.client_secret),
            (self.refresh_token_str, self.refresh_token)]
        if self.headers:
            self.token_config_list = token_keys
        else:
            self.config_list.extend(token_keys)
        self.warn_config_list = [(self.redirect_uri_str, self.redirect_uri)]

    @staticmethod
    def looks_like_password(value):
        """
        Decides whether a Filter value is a credential and not a campaign.

        The Reddit row of import_config.csv maps the processor's generic
        Filter box onto this api's password, so the same value has
        historically held an account password.  Anything that looks like
        one is left as the password and never used to filter data.

        :param value: The raw Filter value from the config
        :return: True when the value looks like a password
        """
        if not value:
            return False
        value = str(value).strip()
        if not value or value.isdigit():
            return False
        if len(value) < 8 or any(x.isspace() for x in value):
            return False
        if set(value) & RedApi.password_symbols:
            return True
        separators = set('_-.')
        if len(value) < 12 or set(value) & separators:
            return False
        classes = [any(x.islower() for x in value),
                   any(x.isupper() for x in value),
                   any(x.isdigit() for x in value)]
        return sum(classes) >= 3

    def resolve_campaign_filter(self):
        """
        Splits the single Filter value into a password or a campaign filter.

        Prefers an explicit campaign_filter key when one is present, else
        falls back to the password key that import_config.csv writes.  The
        raw value is never logged since it may be a credential.

        :return: The resolved campaign filter, or None
        """
        raw = self.config.get(self.campaign_filter_str)
        from_password = False
        if not raw:
            raw = self.config.get(self.password_str)
            from_password = True
        if not raw or self.looks_like_password(raw):
            self.campaign_filter = None
            return self.campaign_filter
        self.campaign_filter = str(raw).strip()
        if from_password:
            logging.info('Filter value does not look like a password, '
                         'using it to filter on {}.'.format(
                            self.campaign_col))
        return self.campaign_filter

    def filter_df_on_campaign(self, df):
        """
        Filters the df down to the campaigns matching the campaign filter.

        Hands the work to the shared helper, which keeps the unfiltered df
        when nothing matches and records the match so the app can flag the
        card, the same as the other apis.

        :param df: The dataframe of reporting data to filter
        :return: The filtered dataframe
        """
        if not self.campaign_filter:
            return df
        return utl.filter_df_on_campaign(df, [self.campaign_filter],
                                         self.campaign_col)

    def check_config(self):
        """Names each blank key; skips the card when the pull needs it."""
        effect = self.api_warn_effect if self.api else self.browser_warn_effect
        utl.check_blank_config(self.warn_config_list, self.config_file,
                               self.vendor_name, effect)
        utl.check_blank_config(self.token_config_list, self.config_file,
                               self.vendor_name, self.reused_token_effect)
        return utl.check_blank_config(
            self.config_list, self.config_file, self.vendor_name)

    def get_data_default_check(self, sd, ed, fields):
        if sd is None:
            sd = dt.datetime.today() - dt.timedelta(days=1)
        if ed is None or ed.date() == dt.datetime.today().date():
            ed = dt.datetime.today()
        for val in utl.report_fields(fields):
            self.account = val
        return sd, ed

    def authorize_api(self, username, password, new_email):
        self.username = username
        self.password = password
        self.sw = utl.SeleniumWrapper(headless=self.headless)
        try:
            self.browser = self.sw.browser
            self.sw.go_to_url(self.base_url)
            sign_in_result = self.sign_in()
            if sign_in_result:
                ham_xpath = ('//*[@id="app"]/div/div/div[1]/div/div[1]/'
                             'button[1]')
                users_xpath = ('/html/body/div[12]/div/div[2]/div/nav/div/'
                               'div[2]/div/div[1]/a/div/span')
                invite_xpath = ('//*[@id="app"]/div/div/div[2]/div[2]/div/'
                                'div/div[1]/div/button/div')
                admin_xpath = ('/html/body/div[5]/div/div/div/div/div[2]'
                               '/div[2]/div/div/div[2]/div')
                xpaths = [ham_xpath, users_xpath, invite_xpath, admin_xpath]
                for xpath in xpaths:
                    self.sw.click_on_xpath(xpath)
                email_xpath = """//*[@id="react-select-9-input"]"""
                elem = self.browser.find_element(By.XPATH, email_xpath)
                elem.send_keys(new_email)
                next_xpath = ('/html/body/div[5]/div/div/div/div/'
                              'span[2]/button[2]/div')
                account_xpath = ('/html/body/div[5]/div/div/div/div/div[1]/'
                                 'div[1]/div[2]/div[2]/div[1]/div[2]/div/div/'
                                 'label/input')
                new_admin_xpath = ('/html/body/div[5]/div/div/div/div/div[1]/'
                                   'div[2]/div[2]/div/div/div[3]')
                confirm_xpath = ('/html/body/div[5]/div/div/div/div/span[2]/'
                                 'button[3]/div')
                xpaths = [admin_xpath, next_xpath, account_xpath,
                          new_admin_xpath, confirm_xpath]
                for xpath in xpaths:
                    self.sw.click_on_xpath(xpath)
                logging.info('Successfully invited for {}'.format(username))
            else:
                logging.warning('Sign in failed for {}'.format(username))
        finally:
            self.sw.quit()

    def sign_in(self, attempt=0):
        logging.info('Signing in.: Attempt {}'.format(attempt))
        login_sel = ['log in', 'sign in']
        login_sel = ["[translate(normalize-space(text()), "
                     "'ABCDEFGHIJKLMNOPQRSTUVWXYZ', "
                     "'abcdefghijklmnopqrstuvwxyz')='{}']".format(x)
                     for x in login_sel]
        try:
            self.sw.click_on_xpath('//*[@id="Content"]/h2/a')
            self.sw.random_delay()
        except ex.NoSuchElementException as e:
            logging.warning('No logo, attempting footer.  Error: {}'.format(e))
            try:
                self.sw.click_on_xpath('//*[@id="Footer"]/p[2]/a')
                self.sw.random_delay()
            except ex.NoSuchElementException as e:
                logging.warning(
                    'No footer, attempting log in link.  Error: {}'.format(e))
                try:
                    self.sw.click_on_xpath('//a{}'.format(login_sel[0]))
                    self.sw.random_delay()
                except ex.NoSuchElementException as e:
                    logging.warning('Could not find Log In, rechecking.'
                                    '  Error: {}'.format(e))
                    self.sw.click_on_xpath("//*{}".format(login_sel[0]))
                    self.browser.switch_to.window(
                        self.browser.window_handles[-1])
        try:
            self.sw.browser.switch_to.alert.accept()
        except selenium.common.exceptions.NoAlertPresentException as e:
            logging.info('No alert: {}'.format(e))
        user_pass = [(self.username, '//*[@id="login-username"]'),
                     (self.password, '//*[@id="login-password"]')]
        for item in user_pass:
            elem = self.browser.find_element(By.XPATH, item[1])
            elem.send_keys(item[0])
            self.sw.random_delay(0.3, 1)
            if item[0] == self.password:
                try:
                    elem.send_keys(Keys.ENTER)
                    self.sw.random_delay(1, 2)
                except ex.ElementNotInteractableException:
                    logging.info('Could not find field for {}'.format(item))
                except ex.StaleElementReferenceException:
                    logging.info('Could not find field for {}'.format(item))
        elem_id = 'automation-dashboard-viewSetUp'
        elem_load = self.sw.wait_for_elem_load(
            elem_id=elem_id, raise_exception=False)
        if not elem_load:
            logging.warning('{} did not load'.format(elem_id))
            self.sw.take_screenshot(file_name='reddit_error.jpg')
            self.sw.browser.execute_script(
                "window.scrollTo(0, document.body.scrollHeight);")
            self.sw.take_screenshot(file_name='reddit_error_2.jpg')
            return False
        error_xpath = '/html/body/div/div/div[2]/div/form/fieldset[2]/div'
        try:
            self.browser.find_element(By.XPATH, error_xpath)
            logging.warning('Incorrect password, returning empty df.')
            return False
        except:
            pass
        if self.browser.current_url[:len(self.base_url)] != self.base_url:
            self.sw.go_to_url(self.base_url)
        else:
            logo_xpath = '//*[@id="app"]/div/div/div[1]/div/div[2]/a'
            self.sw.click_on_xpath(logo_xpath, sleep=5)
        if 'adsregister' in self.browser.current_url:
            logging.warning('Could not log in check username and password.')
            return False
        return True

    def set_breakdowns(self):
        logging.info('Setting breakdowns.')
        bd_xpath = '//button[contains(normalize-space(),"Breakdown")]'
        elem_found = self.sw.wait_for_elem_load(elem_id=bd_xpath,
                                                selector=self.sw.select_xpath)
        try:
            self.sw.click_on_xpath(bd_xpath)
        except ex.NoSuchElementException as e:
            msg = 'Could not click elem_found {}: {}'.format(elem_found, e)
            logging.warning(msg)
            self.sw.take_screenshot(file_name='reddit_error.jpg')
        bd_date_xpath = '//button[contains(normalize-space(),"Date")]'
        self.sw.click_on_xpath(bd_date_xpath)

    def get_cal_month(self, lr=1):
        cal_class = 'DayPicker-Caption'
        month = self.browser.find_elements(By.CLASS_NAME, cal_class)
        month = month[lr - 1].text
        month = dt.datetime.strptime(month, '%B %Y')
        if lr == 2:
            last_day = calendar.monthrange(month.year, month.month)[1]
            month = month.replace(day=last_day)
        return month

    @staticmethod
    def get_comparison(lr=1):
        if lr == 1:
            comp = operator.gt
        else:
            comp = operator.lt
        return comp

    def change_month(self, date, lr, month):
        cal_el = self.browser.find_elements(
            By.CLASS_NAME, "DayPicker-NavButton")
        cal_el = cal_el[lr - 1]
        month_diff = abs((((month.year - date.year) * 12) +
                          month.month - date.month))
        for x in range(month_diff):
            self.sw.click_on_elem(cal_el, sleep=1)

    def go_to_month(self, date, left_month, right_month):
        if date < left_month:
            self.change_month(date, 1, left_month)
        if date > right_month:
            self.change_month(date, 2, right_month)

    def click_on_date(self, date):
        date = dt.datetime.strftime(date, '%a %b %d %Y')
        cal_date_xpath = "//div[@aria-label='{}']".format(date)
        self.sw.click_on_xpath(cal_date_xpath)

    def find_and_click_date(self, date, left_month, right_month):
        self.go_to_month(date, left_month, right_month)
        self.click_on_date(date)

    def set_date(self, date):
        left_month = self.get_cal_month(lr=1)
        right_month = self.get_cal_month(lr=2)
        self.find_and_click_date(date, left_month, right_month)

    def open_calendar(self, base_xpath):
        cal_button_xpath = '/div/div/div'
        cal_xpath = base_xpath + cal_button_xpath
        self.sw.click_on_xpath(cal_xpath)
        cal_table_xpath = '/html/body/div[8]/div/table/tbody/tr'
        return cal_table_xpath

    def set_dates(self, sd, ed, base_xpath=None):
        logging.info('Setting dates to {} and {}.'.format(sd, ed))
        self.open_calendar(base_xpath)
        self.set_date(sd)
        self.set_date(ed)
        elem = self.browser.find_elements(
            By.XPATH, "//*[contains(text(), 'Update')]")
        if len(elem) > 1:
            elem = elem[1]
        else:
            elem = elem[0]
        self.sw.click_on_elem(elem)

    def click_individual_metrics(self):
        for metric in self.video_metrics:
            xpath = '{}{}"]'.format(self.base_metric, metric)
            self.sw.click_on_xpath(xpath, sleep=1)

    def click_grouped_metrics(self):
        xpath = '//span[contains(normalize-space(), "All metrics")]'
        elems = self.sw.browser.find_elements(By.XPATH, xpath)
        for elem in elems[1:]:
            elem.click()

    def set_metrics(self):
        logging.info('Setting metrics.')
        columns_xpath = '//div[text()="Columns"]'
        customize_columns_xpath = ('//button[contains(normalize-space(),'
                                   '"Customize Columns")]')
        self.sw.click_on_xpath(columns_xpath)
        self.sw.click_on_xpath(customize_columns_xpath)
        self.click_grouped_metrics()
        apply_button_xpath = '//div[text()="Apply"]'
        self.sw.click_on_xpath(apply_button_xpath)

    def export_to_csv(self):
        logging.info('Downloading created report.')
        utl.dir_check(self.temp_path)
        export_xpath = '//button[contains(normalize-space(), "Export report")]'
        self.sw.click_on_xpath(export_xpath)
        download_xpath = (
            '//button[contains(normalize-space(), "Download .csv")]')
        try:
            self.sw.click_on_xpath(download_xpath)
        except ex.TimeoutException as e:
            logging.warning('Timed out - attempting again. {}'.format(e))
            self.sw.click_on_xpath(download_xpath)

    def get_base_xpath(self):
        base_app_xpath = '//*[@id="app"]/div/div[1]/div[2]/div'
        try:
            self.browser.find_element(By.XPATH, base_app_xpath)
        except ex.NoSuchElementException:
            base_app_xpath = base_app_xpath[:-3]
        base_app_xpath += '/'
        return base_app_xpath

    def create_report(self, sd, ed):
        logging.info('Creating report.')
        base_app_xpath = self.get_base_xpath()
        self.set_breakdowns()
        self.set_dates(sd, ed, base_xpath=base_app_xpath)
        self.set_metrics()
        self.export_to_csv()

    def change_account(self):
        drop_class = 'automation-account-name'
        elem = self.browser.find_elements(By.CLASS_NAME, drop_class)
        elem[0].click()
        account_xpath = '//a[text()="{}"]'.format(self.account)
        self.sw.click_on_xpath(account_xpath)

    def get_auth_url(self, state='lqadata', redirect_uri=None, scope=None,
                     old_ui=False):
        if not redirect_uri:
            redirect_uri = self.redirect_uri
        if not scope:
            scope = self.default_scope
        params = {
            "client_id": self.client_id,
            "response_type": "code",
            "state": state,
            "redirect_uri": redirect_uri,
            "duration": "permanent",
            "scope": scope,
        }
        url = self.auth_url
        if old_ui:
            url = url.replace('www.reddit.com', 'old.reddit.com')
        return f"{url}?{urlencode(params)}"

    def get_user_agent(self, user_agent=None):
        """UA for OAuth calls — Reddit rejects generic agents."""
        return user_agent if user_agent else self.redirect_uri

    def get_access_token(self):
        url = self.access_token_url
        headers = {
            'Content-Type': 'application/x-www-form-urlencoded',
            'User-Agent': self.redirect_uri
        }
        data = {
            'grant_type': 'refresh_token',
            'refresh_token': self.refresh_token
        }
        auth = HTTPBasicAuth(self.client_id, self.client_secret)
        r = requests.post(url, headers=headers, data=data, auth=auth,
                          timeout=utl.REQUEST_TIMEOUT)
        self.access_token = r.json()['access_token']
        self.headers = {'Accept': 'application/json',
                        'Authorization': 'Bearer {}'.format(self.access_token)}

    def exchange_code(self, code, redirect_uri=None, user_agent=None,
                      timeout=15):
        """Trade an authorization code for a token dict."""
        if not redirect_uri:
            redirect_uri = self.redirect_uri
        headers = {
            'Content-Type': 'application/x-www-form-urlencoded',
            'User-Agent': self.get_user_agent(user_agent)
        }
        data = {
            'grant_type': 'authorization_code',
            'code': code,
            'redirect_uri': redirect_uri
        }
        auth = HTTPBasicAuth(self.client_id, self.client_secret)
        r = requests.post(self.access_token_url, headers=headers,
                          data=data, auth=auth, timeout=timeout)
        return r.json()

    def get_identity(self, user_agent=None, timeout=10):
        """Username for the current access token (identity scope)."""
        headers = {
            'Authorization': 'Bearer {}'.format(self.access_token),
            'User-Agent': self.get_user_agent(user_agent)
        }
        try:
            r = requests.get(self.identity_url, headers=headers,
                             timeout=timeout)
        except requests.exceptions.RequestException:
            return None
        if r.status_code != 200:
            return None
        return r.json().get('name')

    def check_liveness(self, timeout=8, user_agent=None):
        """True when the refresh token still grants an access token."""
        headers = {
            'Content-Type': 'application/x-www-form-urlencoded',
            'User-Agent': self.get_user_agent(user_agent)
        }
        data = {
            'grant_type': 'refresh_token',
            'refresh_token': self.refresh_token
        }
        auth = HTTPBasicAuth(self.client_id, self.client_secret)
        try:
            r = requests.post(self.access_token_url, headers=headers,
                              data=data, auth=auth, timeout=timeout)
        except requests.exceptions.RequestException:
            return False
        if r.status_code != 200:
            return False
        token = r.json()
        if 'access_token' not in token:
            return False
        self.access_token = token['access_token']
        self.headers = {'Accept': 'application/json',
                        'Authorization': 'Bearer {}'.format(
                            self.access_token)}
        return True

    def check_account_access(self, account_id, timeout=8, user_agent=None):
        """True when the token can see ad account ``account_id`` by id
        or name — the same match the report pull makes."""
        if not account_id or not self.check_liveness(timeout, user_agent):
            return False
        self.username = account_id
        return bool(self.get_account_id())

    def revoke_token(self, user_agent=None, timeout=10):
        """Best-effort revoke of the refresh token at Reddit."""
        if not self.refresh_token:
            return False
        headers = {
            'Content-Type': 'application/x-www-form-urlencoded',
            'User-Agent': self.get_user_agent(user_agent)
        }
        data = {
            'token': self.refresh_token,
            'token_type_hint': 'refresh_token'
        }
        auth = HTTPBasicAuth(self.client_id, self.client_secret)
        try:
            r = requests.post(self.revoke_url, headers=headers,
                              data=data, auth=auth, timeout=timeout)
        except requests.exceptions.RequestException:
            return False
        return r.status_code == 200

    def request_page(self, url, params=None):
        """
        Gets one page of a list, retried while Reddit answers without data

        :param url: The list url, or the next_url of the page before
        :param params: Query params; a next_url already carries its own
        :return: The page as a dict, or None when no page came back
        """
        for x in range(20):
            r = requests.get(url, headers=self.headers, params=params,
                             timeout=utl.REQUEST_TIMEOUT)
            try:
                resp = r.json()
            except json.decoder.JSONDecodeError as e:
                logging.warning(e)
                time.sleep(1)
                continue
            if 'data' in resp:
                return resp
            logging.warning('Data not in response: {}'.format(resp))
            time.sleep(5)
        return None

    def request_list(self, url):
        """
        Gets every row of a list, following each page's next_url

        :param url: The list url
        :return: The rows of every page that came back
        """
        rows = []
        params = {'page.size': self.list_page_size}
        for x in range(self.max_list_pages):
            resp = self.request_page(url, params)
            if resp is None:
                logging.warning('Could not get {}'.format(url))
                break
            rows.extend(resp['data'])
            url = (resp.get('pagination') or {}).get('next_url')
            params = None
            if not url:
                break
        return rows

    def get_all_business_ids(self):
        """
        Get request to business url to retrieve list of business ids

        :return: business ids as a list
        """
        if not self.headers:
            self.get_access_token()
        return [x['id'] for x in self.request_list(self.business_url)]

    def request_ad_accounts(self, business_id):
        """
        Lists the ad accounts a business owns; one shared with it by
        another business is not among them

        :param business_id: Business id to list
        :return: list of ad account dicts, empty when the business never
            answered
        """
        return self.request_list('{}businesses/{}/ad_accounts'.format(
            self.base_api_url, business_id))

    def request_ad_account(self, account_id):
        """
        Reads one ad account by id, which also finds an account shared
        with the login's business from another business

        :param account_id: The a2_ ad account id
        :return: The ad account dict, empty when the login cannot read it
        """
        url = '{}ad_accounts/{}'.format(self.base_api_url, account_id)
        r = requests.get(url, headers=self.headers,
                         timeout=utl.REQUEST_TIMEOUT)
        if r.status_code != 200:
            return {}
        try:
            return (r.json() or {}).get('data') or {}
        except ValueError:
            return {}

    def get_ad_accounts_by_business(self, business_ids):
        """
        Loops through provided business ids list to get the ad account
        whose id or name matches username

        :param business_ids: List of business ids
        :return: account_id that matches username or blank
        """
        account_id = ''
        for business_id in business_ids:
            ad_accounts = self.request_ad_accounts(business_id)
            matches = [
                x for x in ad_accounts if self.username.lower() in
                (x['id'].lower(), (x.get('name') or '').lower())]
            if matches:
                account_id = matches[0]['id']
                self.time_zone_id = matches[0].get(
                    'time_zone_id', self.time_zone_id)
                break
        return account_id

    @staticmethod
    def timezone_to_utc(dt_naive, timezone='America/Los_Angeles'):
        """
        Converts a datetime to the specified timezone dt str

        :param dt_naive: A datetime without timezone information
        :param timezone: Str of the timezone to convert
        :return: The full str of the datetime with timezone
        """
        tz = pytz.timezone(timezone)
        zero_time = dt_naive.replace(minute=0, second=0, microsecond=0)
        dt_local = tz.localize(zero_time)
        dt_utc = dt_local.astimezone(pytz.utc)
        return dt_utc.strftime('%Y-%m-%dT%H:%M:%SZ')

    def report_body(self, sd, ed, breakdowns, fields,
                    conversion_metrics=None):
        """
        Builds a report request in the account's time zone.  Leaving DATE
        out of the breakdowns makes Reddit total the range in one row per
        object, which is what a whole range reach report needs; DATE on
        its own gives the account one row per day.

        :param sd: Start date to pull from
        :param ed: End date to pull to
        :param breakdowns: Report breakdowns, one row per combination
        :param fields: Report fields, in the api's upper case names
        :param conversion_metrics: Conversion fields with their action
            sources, left off a reach report
        :return: The request body
        """
        data = {'starts_at': self.timezone_to_utc(sd, self.time_zone_id),
                'ends_at': self.timezone_to_utc(ed, self.time_zone_id),
                'breakdowns': breakdowns,
                'fields': fields,
                'time_zone_id': self.time_zone_id}
        if conversion_metrics:
            data['conversion_metrics'] = conversion_metrics
        return {'data': data}

    def daily_body(self, sd, ed, events=None):
        """
        The daily ad report: every delivery, video and conversion field,
        one row per ad per day

        :param sd: Start date to pull from
        :param ed: End date to pull to
        :param events: The account's custom event names by slot
        :return: The request body
        """
        by_source = self.conversion_fields + [
            self.custom_event_field.format(slot, metric)
            for slot, metric in itertools.product(
                events or {}, self.custom_event_metrics)]
        website_only = [x for x in self.custom_events_dict()
                        if x not in by_source]
        conversion_metrics = [
            {'conversion_field': x, 'action_sources': self.action_sources}
            for x in by_source]
        conversion_metrics += [
            {'conversion_field': x, 'action_sources': self.website_sources}
            for x in website_only]
        return self.report_body(sd, ed, self.daily_breakdowns,
                                self.daily_fields, conversion_metrics)

    def request_data(self, url):
        """
        One get for a lookup the pull can go on without, so a failure is
        logged rather than retried or raised.

        :param url: The url to get
        :return: The response's data, None when Reddit sent none
        """
        try:
            resp = requests.get(url, headers=self.headers).json()
        except (requests.exceptions.RequestException, ValueError) as e:
            logging.warning('No answer from {}: {}'.format(url, e))
            return None
        if not isinstance(resp, dict) or 'data' not in resp:
            logging.warning('Data not in response: {}'.format(resp))
            return None
        return resp['data']

    def get_custom_events(self, account_id):
        """
        Names the account's custom event slots.  A report only numbers
        them, CONVERSION_CUSTOM_EVENT_1 and up, and the number is the
        event's place in the pixel's list of custom events, so it moves
        when an event is added.  An account with no pixel or several has
        no one list to number from and gets no names.

        :param account_id: Account ID to pull as a str
        :return: Dict of slot number to custom event name
        """
        url = '{}ad_accounts/{}/pixels'.format(self.base_api_url, account_id)
        pixels = self.request_data(url) or []
        if len(pixels) != 1:
            logging.warning('Custom events not named, account {} has {} '
                            'pixels.'.format(account_id, len(pixels)))
            return {}
        url = '{}pixels/{}/last_fired_at'.format(
            self.base_api_url, pixels[0]['id'])
        fired = self.request_data(url) or {}
        names = [x.get('name') for x in fired.get('custom_events') or []]
        names = names[:self.custom_event_slots]
        return {i + 1: x for i, x in enumerate(names) if x}

    def custom_event_cols(self, events, metrics=None):
        """
        Pairs each column a custom event slot comes back in with the
        column it is written as, named for the event so it holds the same
        event when the slots move.

        :param events: The account's custom event names by slot
        :param metrics: The metrics to pair, every one pulled by default
        :return: Dict of the report's column to the named column
        """
        cols = {}
        for (slot, name), metric, suffix in itertools.product(
                events.items(), metrics or self.custom_event_metrics,
                self.source_suffixes.values()):
            tail = '{}{}'.format(metric.lower(), suffix)
            old_col = self.custom_event_field.format(slot, tail).lower()
            cols[old_col] = self.custom_event_col.format(name, tail)
        return cols

    def name_custom_events(self, df, events):
        """
        Adds the named custom event columns, their values in currency.
        The numbered website columns stay as they were for the vendor
        matrices that already read them; the numbered columns for the
        other action sources are new with the names, so they are dropped.

        :param df: The report rows
        :param events: The account's custom event names by slot
        :return: The rows with a column per event, metric and source
        """
        cols = {k: v for k, v in self.custom_event_cols(events).items()
                if k in df.columns and v not in df.columns}
        named = df[list(cols)].rename(columns=cols)
        value_cols = self.custom_event_cols(events, [self.value_metric])
        value_cols = [x for x in value_cols.values() if x in named.columns]
        named[value_cols] = named[value_cols] / self.value_divisor
        legacy_cols = [x.lower() for x in self.custom_events_dict()]
        df = df.drop(columns=[x for x in cols if x not in legacy_cols])
        return pd.concat([df, named], axis=1)

    def values_to_currency(self, df):
        """
        Reddit reports a conversion's total value in hundredths of the
        account's currency.  The numbered custom event columns are left
        as Reddit sent them.

        :param df: The report rows
        :return: The rows with purchase and sign up value in currency
        """
        prefixes = tuple(x.lower() for x in self.value_fields)
        value_cols = [x for x in df.columns if x.startswith(prefixes)]
        df[value_cols] = df[value_cols] / self.value_divisor
        return df

    def get_report(self, account_id, sd, ed, body=None):
        """
        Given an account_id requests a report for the start and end dates,
        following the pages until the last.

        :param account_id: Account ID to pull as a str
        :param sd: Start date to pull from
        :param ed: End date to pull to
        :param body: The request body, the daily ad report's by default
        :return: List of the report's rows as dicts
        """
        response_list = []
        next_url = '{}ad_accounts/{}/reports'.format(self.base_api_url,
                                                     account_id)
        if body is None:
            body = self.daily_body(sd, ed)
        params = {'page.size': 1000}
        for attempt in range(1000):
            msg = ('Getting account {} data from {} to {} {}.  '
                   'Attempt {}').format(
                account_id, sd, ed, self.time_zone_id, attempt + 1)
            logging.info(msg)
            r = requests.post(next_url, headers=self.headers, json=body,
                              params=params, timeout=utl.REQUEST_TIMEOUT)
            try:
                response = r.json()
            except requests.exceptions.JSONDecodeError as e:
                logging.warning(e)
                continue
            if 'data' not in response:
                logging.warning('Data not in response: {}'.format(response))
                break
            response_list.extend(response['data']['metrics'])
            next_url = response['pagination']['next_url']
            if not next_url:
                break
        if next_url:
            logging.warning('Additional pages not retrieved.')
        logging.info('All reports retrieved.')
        return response_list

    def get_object_names_from_df(self, df, col='ad_id', new_col='ad_group_id'):
        """
        Loops through unique values in col of dataframe to get names from api

        :param df: Dataframe to loop over
        :param col: Column with id to get names from
        :param new_col: New id column created
        :return: Dataframe with the name added
        """
        ad_info_list = []
        url_str = col.replace('_id', 's')
        new_col_name = col.replace('_id', '')
        if col not in df.columns:
            logging.warning('Column {} not in dataframe'.format(col))
            return df
        ad_ids = df[col].unique()
        logging.info('Getting names for {} {}'.format(len(ad_ids), url_str))
        for ad_id in ad_ids:
            url = '{}{}/{}'.format(self.base_api_url, url_str, ad_id)
            name = ''
            ad_data = {}
            for x in range(20):
                r = requests.get(url, headers=self.headers,
                                 timeout=utl.REQUEST_TIMEOUT)
                try:
                    resp_json = r.json()
                except json.decoder.JSONDecodeError as e:
                    logging.warning(e)
                    time.sleep(1)
                    continue
                ad_data = resp_json.get('data', {})
                name = ad_data.get('name')
                if name:
                    break
                logging.warning('No name in response: {}'.format(resp_json))
                time.sleep(1)
            ad_info = {
                col: ad_id,
                new_col_name: name
            }
            if new_col:
                ad_info[new_col] = ad_data.get(new_col)
            ad_info_list.append(ad_info)
        tdf = pd.DataFrame(ad_info_list)
        df = pd.merge(df, tdf, on=col, how='left')
        return df

    def add_names_to_df(self, df, level_col='ad_id'):
        """
        Takes a dataframe with an object id, adds names for that object
        and each one above it up to the campaign

        :param df: Dataframe with ad_id, ad_group_id or campaign_id
        :param level_col: The id column the rows carry, the ad's for the
            daily report
        :return: Dataframe with names added
        """
        object_types = [
            ('ad_id', 'ad_group_id'),
            ('ad_group_id', 'campaign_id'),
            ('campaign_id', '')]
        id_cols = [x[0] for x in object_types]
        for object_type in object_types[id_cols.index(level_col):]:
            col = object_type[0]
            new_col = object_type[1]
            df = self.get_object_names_from_df(df, col=col, new_col=new_col)
        return df

    def report_to_df(self, response_list, events=None):
        """
        Creates a dataframe from a list of dicts.

        :param response_list: List of dicts with ad_id date and metrics
        :param events: The account's custom event names by slot
        :return: The dataframe with all requested data
        """
        logging.info('Attempting to create df of {} rows'.format(
            len(response_list)))
        df = pd.DataFrame(response_list)
        if df.empty:
            df = pd.DataFrame(columns=list(self.cols.keys()))
        if self.spend_col in df.columns:
            df[self.spend_col] = df[self.spend_col] / 1_000_000
        df = self.values_to_currency(df)
        df = self.name_custom_events(df, events or {})
        df = self.add_names_to_df(df)
        df = self.rename_columns(df)
        return df

    def rename_columns(self, df):
        """
        Renames the df columns to match manual export

        :param df: The dataframe for columns to change
        :return: Dataframe with renamed columns
        """
        df = df.rename(columns=self.cols)
        return df

    def get_account_id(self):
        """
        Finds the ad account the username names: an a2_ id is read
        directly, else every business's accounts are matched by id or name

        :return: account_id that matches self.username, or blank
        """
        if not self.headers:
            self.get_access_token()
        username = self.username.strip().lower()
        if username.startswith(self.account_prefix):
            account = self.request_ad_account(username)
            if account.get('id'):
                self.time_zone_id = account.get(
                    'time_zone_id', self.time_zone_id)
                return account['id']
        business_ids = self.get_all_business_ids()
        return self.get_ad_accounts_by_business(business_ids)

    def pull_account_id(self):
        """
        The account id a pull reads, logging why the pull is empty without it

        :return: account_id that matches self.username, or blank
        """
        account_id = self.get_account_id()
        if not account_id:
            logging.warning(
                'Reddit ad account {} was not found: this login cannot '
                'open it and none of its businesses list it.'.format(
                    self.username))
        return account_id

    def get_data_api(self, sd, ed, fields=None):
        """
        Pulls data for specified start and end date from api using requests,
        then adds the whole range reach rows under the daily rows.

        :param sd: The start date to pull from
        :param ed: The end date to pull to
        :param fields: The API_FIELDS values from the vendor matrix
        :return: df The dataframe of data from the platform
        """
        df = pd.DataFrame()
        account_id = self.pull_account_id()
        if not account_id:
            return df
        if utl.in_utc(fields):
            self.time_zone_id = 'UTC'
        events = self.get_custom_events(account_id)
        body = self.daily_body(sd, ed, events)
        r = self.get_report(account_id, sd, ed, body)
        df = self.report_to_df(r, events)
        if utl.pull_reach(fields):
            df = pd.concat([df, self.request_reach(account_id, sd, ed)],
                           ignore_index=True)
        return df

    @property
    def reach_cols(self):
        """
        Every column a reach row fills, so importhandler can find the reach
        rows a merged raw file already holds and replace them.

        :return: List of suffixed reach and frequency column names
        """
        return utl.reach_columns(list(self.reach_metrics.values()),
                                 [x['suffix'] for x in self.reach_reports])

    def request_reach(self, account_id, sd, ed):
        """
        Pulls one row per campaign and per ad group for the whole range,
        so Reddit counts each person once across it, and one row per day
        for the account, each day's people counted once across every
        campaign.  Reddit answers any range in one report, so none is
        skipped, but it only holds reach from June 2024.  It cannot narrow
        an account row to the card's campaigns, so a card with a campaign
        filter gets no daily account reach rather than the whole account's.

        :param account_id: Account ID to pull as a str
        :param sd: The start date to pull from
        :param ed: The end date to pull to
        :return: df of reach rows, their measures suffixed per level
        """
        fields = [x.upper() for x in self.reach_metrics]
        df = pd.DataFrame()
        for report in self.reach_reports:
            if not report['id_col'] and utl.platform_reach_blocked(
                    self.vendor_name, self.campaign_filter):
                continue
            body = self.report_body(sd, ed, [report['breakdown']], fields)
            rows = self.get_report(account_id, sd, ed, body)
            df = pd.concat([df, self.reach_to_df(rows, report, ed)],
                           ignore_index=True)
        return df

    def reach_to_df(self, response_list, report, ed):
        """
        Names one reach report's objects, suffixes its measures and
        dates its rows: a whole range row to the end of the range, so
        each run's row replaces the last, and a daily account row to
        its own day.

        :param response_list: The report's rows as dicts
        :param report: The reach_reports entry pulled
        :param ed: The end date the reach covers
        :return: The rows named, renamed and dated
        """
        df = pd.DataFrame(response_list)
        if df.empty:
            return df
        if report['id_col']:
            df = self.add_names_to_df(df, level_col=report['id_col'])
        date = '' if self.date_col in df.columns else ed.strftime('%Y-%m-%d')
        return self.rename_columns(utl.suffix_reach(
            df, self.reach_metrics, report['suffix'], self.date_col, date))

    def get_data(self, sd=None, ed=None, fields=None):
        """
        Main function to get data. Checks whether to use api or selenium.

        :param sd: The start date to pull from
        :param ed: The end date to pull to
        :param fields: Additional field information
        :return: The dataframe of data from the platform.
        """
        sd, ed = self.get_data_default_check(sd, ed, fields)
        if self.api:
            df = self.get_data_api(sd, ed, fields)
        else:
            df = self.get_data_selenium(sd, ed)
        df = self.filter_df_on_campaign(df)
        return df

    def get_reach(self, sd=None, ed=None, fields=None):
        """
        Only the reach rows, the whole range campaign and ad group rows
        and the daily account rows, for a caller whose delivery range is
        shorter than the range reach has to cover: importhandler trims a
        merge card's delivery to its merge window but pulls reach from the
        card's start date.

        :param sd: Start of the reach range
        :param ed: End of the reach range
        :param fields: The card's api fields, read only for No Reach
        :return: df of reach rows, their measures suffixed per level
        """
        if not utl.pull_reach(fields):
            return pd.DataFrame()
        sd, ed = self.get_data_default_check(sd, ed, fields)
        account_id = self.pull_account_id()
        if not account_id:
            return pd.DataFrame()
        df = self.request_reach(account_id, sd, ed)
        return self.filter_df_on_campaign(df)

    def get_data_selenium(self, sd, ed):
        self.sw = utl.SeleniumWrapper(headless=self.headless)
        try:
            self.browser = self.sw.browser
            sign_in_result = False
            for x in range(3):
                self.sw.go_to_url(self.base_url)
                sign_in_result = self.sign_in(attempt=x + 1)
                if sign_in_result:
                    break
            if not sign_in_result:
                return pd.DataFrame()
            if self.account:
                self.change_account()
            self.create_report(sd, ed)
            df = self.sw.get_file_as_df(self.temp_path)
        finally:
            self.sw.quit()
        return df

    def test_for_account(self, results, acc_col, success_msg, failure_msg):
        account_id = self.get_account_id()
        if account_id:
            success = True
            msg = '{} Account ID found!'.format(success_msg)
        else:
            success = False
            msg = '{} Account ID not found.'.format(failure_msg)
        row = [acc_col, msg, success]
        results.append(row)
        return results

    def test_connection(self, acc_col, camp_col, acc_pre):
        success_msg = 'SUCCESS:'
        failure_msg = 'FAILURE:'
        results = []
        results = self.test_for_account(
            results, acc_col, success_msg, failure_msg)
        return pd.DataFrame(data=results, columns=vmc.r_cols)

    @staticmethod
    def custom_events_dict():
        items = [
            'AVG_VALUE',
            'CLICKS',
            'ECPA',
            'ROAS',
            'TOTAL_ITEMS',
            'TOTAL_VALUE',
            'VIEWS'
        ]
        custom_conversions = {}
        for i in range(1, RedApi.custom_event_slots + 1):
            for item in items:
                conversion = 'CONVERSION_CUSTOM_EVENT_{}_{}'.format(i,item)
                custom_conversions[conversion] = conversion
        return custom_conversions
