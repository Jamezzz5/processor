import os
import json
import yaml
import urllib
import shutil
import logging
import numpy as np
import pandas as pd
import datetime as dt
import reporting.utils as utl
import reporting.calc as cal
import reporting.vmcolumns as vmc
import reporting.dictionary as dct
import reporting.errorreport as er
import reporting.dictcolumns as dctc

log = logging.getLogger()

csv_path = utl.config_path
csv_file = 'Vendormatrix.csv'
csv_full_file = os.path.join(csv_path, csv_file)
plan_key = 'Plan Net'


class VendorMatrix(object):
    def __init__(self, display_log=True):
        if display_log:
            log.info('Initializing Vendor Matrix')
        utl.dir_check(csv_path)
        self.vm = None
        self.vm_df = pd.DataFrame()
        self.vl = []
        self.vks = {api_key: [] for api_key in vmc.api_keys}
        self.ftp_sz_key = []
        self.db_dna_key = []
        self.s3_dna_key = []
        self.azu_dna_key = []
        self.vm_rules_dict = {}
        self.ven_param = None
        self.plan_omit_list = None
        self.process_omit_list = None
        self.tdf = None
        self.df = None
        self.reach_rows = []
        self.unreadable = False
        self.vm_parse()
        self.vm_import_keys()
        self.vm_rules()
        self.make_omit_lists()
        self.sort_vendor_list()

    @staticmethod
    def read():
        if not os.path.isfile(os.path.join(csv_path, csv_file)):
            logging.info('Creating Vendor Matrix.  Populate it and run again')
            vm = pd.DataFrame(columns=[vmc.vendorkey] + vmc.vmkeys, index=None)
            vm.to_csv(csv_full_file, index=False, encoding='utf-8')
        vm = utl.import_read_csv(csv_file, csv_path)
        return vm

    def write(self):
        """Write the matrix to its file; False when the disk refused it,
        or when the file last read back unreadable: the matrix is then a
        blank stand-in, and writing it would wipe every source."""
        if self.unreadable:
            logging.error('{} could not be read, so it was not overwritten.'
                          ''.format(csv_full_file))
            return False
        rules = [x for x in self.vm_df.columns if 'RULE' in x]
        cols = [vmc.vendorkey] + vmc.vmkeys + rules
        miss_cols = [x for x in cols if x not in self.vm_df.columns]
        if miss_cols:
            for miss_col in miss_cols:
                self.vm_df[miss_col] = ''
        return utl.write_file(self.vm_df[cols], csv_full_file, atomic=True)

    @staticmethod
    def blank_df():
        """Returns an empty vendor matrix carrying every expected column."""
        return pd.DataFrame(columns=[vmc.vendorkey] + vmc.vmkeys)

    def vm_col_check(self, df):
        """Restores the columns the vendor matrix file did not supply.

        :param df: the vendor matrix as read from disk
        :returns: a df holding the vendor key and every vm column
        """
        self.unreadable = df is None or vmc.vendorkey not in df.columns
        if self.unreadable:
            logging.warning('Could not read {}.  Continuing with a blank '
                            'vendor matrix.'.format(csv_full_file))
            return self.blank_df()
        for col in [x for x in [vmc.vendorkey] + vmc.vmkeys
                    if x not in df.columns]:
            df[col] = ''
        return df

    def plan_net_check(self):
        if (vmc.vendorkey not in self.vm.columns or
                not self.vm[vmc.vendorkey].isin(['Plan Net']).any()):
            logging.warning('No Plan Net key in Vendor Matrix.  Add it.')
            return False
        return True

    def add_file_name_col(self):
        if isinstance(self.vm_df, pd.DataFrame):
            self.vm_df[vmc.filename_true] = self.vm_df[vmc.filename].str.split(
                utl.sheet_name_splitter).str[0]
        return self.vm_df

    def vm_parse(self, df=pd.DataFrame()):
        if not df.empty:
            self.vm_df = df
        else:
            self.vm_df = self.read()
        self.vm_df = self.vm_col_check(self.vm_df)
        self.vm_df = self.add_file_name_col()
        self.vm = self.vm_df.copy()
        self.plan_net_check()
        drop = self.vm.columns[self.vm.columns.str.startswith('|')]
        self.vm = utl.col_removal(self.vm, 'vm', drop)
        self.vm = utl.data_to_type(self.vm, [], vmc.datecol, vmc.barsplitcol)
        self.vl = self.vm[vmc.vendorkey].tolist()
        bar_cols = [x for x in vmc.barsplitcol if x in self.vm.columns]
        self.vm[bar_cols] = self.vm[bar_cols].map(lambda x: x.split('|'))
        self.vm = self.vm.set_index(vmc.vendorkey).to_dict()

    def vm_import_keys(self):
        for vk in self.vl:
            vk_split = {vk: vk.split('_')}
            if vk_split[vk][0] == 'API':
                if vk_split[vk][1] in self.vks.keys():
                    self.vks[vk_split[vk][1]].append(vk)
            if vk_split[vk][0] == 'FTP':
                if vk_split[vk][1] == 'Sizmek':
                    self.ftp_sz_key.append(vk)
            if vk_split[vk][0] == 'DB':
                if vk_split[vk][1] == 'DNA':
                    self.db_dna_key.append(vk)
            if vk_split[vk][0] == 'S3':
                if vk_split[vk][1] == 'DNA':
                    self.s3_dna_key.append(vk)
            if vk_split[vk][0] == 'AZU':
                if vk_split[vk][1] == 'DNA':
                    self.azu_dna_key.append(vk)

    def vm_rules(self):
        for key in self.vm:
            key_split = key.split('_')
            if key_split[0] == 'RULE':
                if key_split[1] in self.vm_rules_dict:
                    (self.vm_rules_dict[key_split[1]].
                        update({key_split[2]: key}))
                else:
                    self.vm_rules_dict[key_split[1]] = {key_split[2]: key}

    def make_omit_lists(self):
        self.plan_omit_list = [k for k, v in self.vm[vmc.omit_plan].items()
                               if str(v) == 'PLAN']
        self.process_omit_list = [k for k, v in self.vm[vmc.omit_plan].items()
                                  if str(v) == 'ALL']

    def vendor_set(self, vk):
        ven_param = {x: self.vm[x][vk] for x in self.vm if vk in self.vm[x]}
        return ven_param

    def vm_change_on_key(self, vk, col, new_value):
        idx = self.vm_df[self.vm_df[vmc.vendorkey] == vk].index
        self.vm_change(idx, col, new_value)

    def vm_change(self, index, col, new_value):
        utl.set_cell(self.vm_df, index, col, new_value)

    def get_all_data_sources(self, default_param=None):
        data_sources = self.get_import_data_sources(default_param=default_param)
        non_import = self.get_data_sources()
        non_import = [x for x in non_import if x.key not in
                      [y.key for y in data_sources]]
        data_sources.extend(non_import)
        return data_sources

    def set_data_sources(self, data_sources):
        for source in data_sources:
            vendor_key = source['original_vendor_key']
            logging.info('Setting datasource for {}.'.format(vendor_key))
            matches = self.vm_df[self.vm_df[vmc.vendorkey] == vendor_key].index
            if matches.empty:
                logging.warning(
                    'Vendor key {} not in vm; skipping.'.format(vendor_key))
                continue
            if len(matches) > 1:
                logging.warning(
                    f'Vendor key {vendor_key} has {len(matches)} '
                    f'duplicates in vm; skipping to avoid cascade.')
                continue
            index = matches[0]
            new_key = source[vmc.vendorkey]
            if new_key != vendor_key:
                other = self.vm_df.index[
                    (self.vm_df[vmc.vendorkey] == new_key)
                    & (self.vm_df.index != index)]
                if not other.empty:
                    logging.warning(
                        f'{vendor_key} -> {new_key} would collide with '
                        f'row(s) {list(other)}; skipping.')
                    continue
            for col in [vmc.autodicplace, vmc.placement, vmc.vendorkey]:
                self.vm_change(index, col, source[col])
            for col in [vmc.autodicord, vmc.fullplacename]:
                new_value = '|'.join(str(x) for x in
                                     source[col].split('\r\n')) \
                    if source[col] else ''
                self.vm_change(index, col, new_value)
            active_metric_cols = list(source['active_metrics'].keys())
            for col in vmc.datacol:
                if col in active_metric_cols:
                    new_value = '|'.join(str(x)
                                         for x in source['active_metrics'][col])
                else:
                    new_value = ''
                self.vm_change(index, col, new_value)
            for i, rule in source['vm_rules'].items():
                for key, val in rule.items():
                    col = 'RULE_{}_{}'.format(i, key)
                    default = col.split(i)
                    post_def = 'POST::{}'.format(default[0])
                    val = str(val)
                    if val.startswith(default[0]) or val.startswith(post_def):
                        if val.endswith(default[1]):
                            continue
                    self.vm_change(index, col, val)
            if 'vm_transform' in source:
                self.vm_change(index, vmc.transform, source['vm_transform'])
        self.write()

    def get_import_data_sources(self, import_type='API_', default_param=None):
        ic = ImportConfig(matrix=self, default_param_ic=default_param)
        current_imports = ic.get_current_imports(import_type, matrix=self)
        vendor_keys = ['{}{}_{}'.format(import_type, x['Key'], x['name'])
                       if x['name'] else '{}{}'.format(import_type, x['Key'])
                       for x in current_imports]
        data_sources = [self.get_data_source(vk) for vk in vendor_keys]
        for ds in data_sources:
            ds.add_import_config_params(import_type, self, ic, current_imports)
        return data_sources

    def get_data_sources(self):
        self.sort_vendor_list()
        return [self.get_data_source(vk) for vk in self.vl]

    def get_data_source(self, vk):
        try:
            self.ven_param = self.vendor_set(vk)
        except KeyError:
            self.ven_param = self.vendor_set('{}_'.format(vk))
        ds = DataSource(vk, self.vm_rules_dict, **self.ven_param)
        return ds

    def vendor_get(self, vk):
        self.ven_param = self.vendor_set(vk)
        logging.info('Initializing {}'.format(vk))
        if vk == plan_key:
            self.tdf = import_plan_data(vk, self.df, self.plan_omit_list,
                                        self.loop_reach_rows(),
                                        **self.ven_param)
        else:
            ds = DataSource(vk, self.vm_rules_dict, **self.ven_param)
            self.tdf = ds.import_data()
            self.reach_rows.append(ds.reach_rows.to_numpy(dtype=bool))
        return self.tdf

    def loop_reach_rows(self):
        """
        Which rows of the loop's data a reach report filled, as each
        card's source marked them on its way in.

        :returns: boolean series over the loop's data, None when the
            cards read do not line up with it row for row
        """
        rows = np.concatenate(self.reach_rows or [np.array([], dtype=bool)])
        if self.df is None or len(rows) != len(self.df):
            if rows.any():
                logging.warning('Reach rows could not be lined up with the '
                                'data, so the plan check reads them too.')
            return None
        return pd.Series(rows, index=self.df.index)

    def set_full_filename(self):
        for col in [vmc.filename, vmc.filename_true]:
            self.vm[col] = {
                x: self.vm[col][x] if '/' in self.vm[col][x]
                else os.path.join(utl.raw_path, self.vm[col][x])
                for x in self.vm[col]}

    def sort_vendor_list(self):
        self.set_full_filename()
        self.vl = self.vm_df[vmc.vendorkey].to_list()
        self.vl = sorted(
            (x for x in self.vl
             if x not in self.process_omit_list
             and os.path.isfile(self.vm[vmc.filename][x].
                                split(utl.sheet_name_splitter)[0])),
            key=lambda x: os.path.getsize(self.vm[vmc.filename][x].
                                          split(utl.sheet_name_splitter)[0]))
        self.vl.append(plan_key)

    def vm_loop(self):
        logging.info('Initializing Vendor Matrix Loop')
        if plan_key not in self.vm[vmc.fullplacename]:
            raise ValueError(
                '{} has no {} row, so there is no plan to process the data '
                'against.  Restore the row and run again.'.format(
                    csv_full_file, plan_key))
        self.df = pd.DataFrame(columns=[vmc.date, dctc.FPN, dctc.PN, dctc.BM])
        self.reach_rows = []
        self.sort_vendor_list()
        for vk in self.vl:
            self.tdf = self.vendor_get(vk)
            self.df = pd.concat(
                [self.df.dropna(axis=1, how="all"),
                 self.tdf.dropna(axis=1, how="all"),],
                ignore_index=True,
            )
        self.df = full_placement_creation(self.df, plan_key, dctc.PFPN,
                                          self.vm[vmc.fullplacename][plan_key])
        if not os.listdir(er.csv_path):
            if os.path.isdir(er.csv_path):
                logging.info('All placements defined.  Deleting Error report'
                             ' directory.')
                os.rmdir(er.csv_path)
        self.df = self.add_api_type(self.df)
        self.df = utl.data_to_type(self.df, vmc.datafloatcol, vmc.datadatecol)
        return self.df

    @staticmethod
    def add_api_type(df):
        """
        Adds the API Type column: the platform behind each row's vendor
        key, so output pivots by platform across cards that were split
        by date or named by hand.  Rows without a vendor key stay as
        they are.

        :param df: the output data, with a Vendor Key column when any
            source loaded
        :returns: the output data with API Type beside it
        """
        if vmc.vendorkey in df.columns:
            df[vmc.apitype] = df[vmc.vendorkey].map(utl.get_api_type)
        return df

    @staticmethod
    def write_output_data(df, output_file):
        try:
            logging.info('Writing to: {}'.format(output_file))
            df.to_csv(output_file, index=False, encoding='utf-8')
            logging.info('Final Output Successfully generated')
        except IOError:
            logging.warning('{} could not be opened.  '
                            'Final Output not updated.'.format(output_file))

    def vm_loop_with_costs(self, output_file):
        df = self.vm_loop()
        df = cal.calculate_cost(df)
        self.write_output_data(df, output_file)
        return df

    @staticmethod
    def get_col_translation():
        """
        Gets a dictionary of column names in the vendormatrix and the commonly
        used ulterior names that correspond to them. Allows for some variation
        in column names to be detected in raw files.

        :return:Dictionary of vendormatrix column names
        """
        data_dict = {
            vmc.date: [vmc.date.lower(), 'Day', 'Reporting Start', 'Start Date',
                       'Flight Start', 'clicked_at_date', 'yearmonth',
                       'start_time', 'start_datetime'],
            vmc.impressions: [vmc.impressions.lower(), 'Planned Impressions',
                              'Delivered Impressions', 'Ad Impressions',
                              'Display Impressions', 'Impressions (Net)',
                              '* Served Impressions', 'show_cnt'],
            vmc.clicks: [vmc.clicks.lower(), 'Link Clicks', 'Ad CLicks',
                         'Ad Clicks', 'Delivered Clicks',
                         'Display Clicks', 'Clicks (Net)', '* Clicks', 'swipes',
                         'click_cnt', 'Link clicks'],
            vmc.cost: ['Spend', 'spend', 'Cost', 'cost', 'totalCost',
                       'Revenue (Adv Currency)', 'Amount Spent (USD)',
                       'Planned Net Cost', 'Budget Delivered', 'Buyer Spend',
                       'stat_cost', 'Advertiser Cost (Adv Currency)',
                       'Billable', 'Advertiser Spending', 'Delivered Spend'],
            vmc.views: ['Views', 'TrueView Views', '10-Second Video Views',
                        'Video Starts', 'Video Started', 'video_views',
                        'total_play', 'Video views'],
            vmc.views25: ['Video played to 25%', 'Video Watches at 25%',
                          'Video First Quartile Completions', 'Video View 25%',
                          'Watches at 25%', 'Video Played 25%', 'quartile_1',
                          'play_first_quartile', 'Video played 25%', '25%',
                          'VIDEO25PC'],
            vmc.views50: ['Video played to 50%', 'Video Watches at 50%',
                          'Video Midpoints', 'Video View 50%', 'Watches at 50%',
                          'Video Played 50%', 'quartile_2', 'play_midpoint',
                          'Video played 50%', '50%', 'VIDEO50PC'],
            vmc.views75: ['Video played to 75%', 'Video Watches at 75%',
                          'Video Third Quartile Completions', 'Video View 75%',
                          'Watches at 75%', 'Video Played 75%', 'quartile_3',
                          'play_third_quartile', 'Video played 75%', '75%',
                          'VIDEO75PC'],
            vmc.views100: ['Video played to 100%', 'Video Watches at 100%',
                           'Video Completions', 'Video View 100%', 'play_over',
                           'Watches at 100%', 'Video Fully Played', '100%',
                           'view_completion', 'Video played 100%',
                           'VIDEO100PC'],
            vmc.video_plays: ['video_play_actions'],
            vmc.engagements: ['post_engagement'],
            vmc.likes: ['like'],
            vmc.comments: ['comment'],
            vmc.shares: ['post'],
            vmc.reactions: ['post_reaction'],
            vmc.revenue: ['Total Revenue', 'sales14d', 'totalSales14d',
                          'Sales Revenue', 'Sales Revenue ($)'],
            vmc.purchase: ['purchases14d', 'totalPurchases14d'],
            vmc.newuser: ['Installs', 'newUsers'],
            vmc.totaluser: ['users'],
            vmc.download: ['Installs'],
            vmc.ga_sessions: ['sessions'],
            vmc.ga_goal1: ['goal1Completions'],
            vmc.ga_goal2: ['goal2Completions'],
            vmc.ga_pageviews: ['pageviews'],
            vmc.ga_bounces: ['bounces'],
            vmc.ga_timeonpage: ['timeOnPage'],
            vmc.ad_recall: ['estimated_ad_recallers'],
            vmc.purchasepi: ['View Based Conversions'],
            vmc.purchasepc: ['Click Based Conversions'],
            vmc.view_imps: ['Video Viewable Impressions',
                            'Display Viewable Impressions'],
            vmc.view_total_imps: ['Video Measured Impressions',
                                  'Display Measured Impressions'],
            vmc.view_fraud: ['Fraud/SIVT Incidents'],
            vmc.conv2: ['all_traffic_visits'],
            vmc.conv3: ['all_traffic_bounce_rate'],
            vmc.conv4: ['all_traffic_pages_per_visit'],
            vmc.conv5: ['all_traffic_average_visit_duration'],
            vmc.conv6: ['desktop_unique_visitors|mobile_unique_visitors'],
            vmc.conv7: ['deduplicated_audience']
        }
        for x in vmc.datacol:
            if x not in data_dict.keys():
                data_dict[x] = []
        return data_dict

    @staticmethod
    def get_placement_col_translation():
        """The raw column names platforms give the placement string,
        most likely first; kept apart from get_col_translation, whose
        callers look up metrics only."""
        return ['Placement Name', 'Placement', 'PSN Placement Name',
                'Order Line Name', 'Line Item Name', 'Line Item',
                'Ad Set Name', 'Ad Group', 'Ad Name']

    @staticmethod
    def get_transform_types():
        return ['MixedDateColumn', 'Pivot', 'Merge', 'MergeReplace',
                'MergeReplaceExclude', 'DateSplit', 'Stack', 'Melt',
                'CombineColumnsUnderscore', 'RawTranslate', 'AddColumn',
                'FilterCol', 'CombineColumns', 'EqualReplace', 'RenameCol',
                'PercentDecode', 'PriceCalculate', 'StringReplaceAll',
                vmc.transform_no_auto_translate]


def raw_file_path(file_name, folder=utl.raw_path):
    """Where a matrix file cell lives on disk, as ``set_full_filename``
    reads it: under ``folder`` unless it carries a directory, sheet
    suffix dropped."""
    file_name = '' if pd.isna(file_name) else str(file_name)
    file_name = file_name.split(utl.sheet_name_splitter)[0]
    if not file_name or '/' in file_name:
        return file_name
    return os.path.join(folder, file_name)


def move_named_file(old_path, new_path):
    """Moves a renamed card's file with its row; an existing destination
    is left alone so a rename never overwrites another card's data."""
    if not old_path or not new_path or old_path == new_path:
        return False
    if not os.path.isfile(old_path):
        return False
    if os.path.exists(new_path):
        logging.warning('%s already exists; leaving %s where it is.',
                        new_path, old_path)
        return False
    shutil.move(old_path, new_path)
    return True


def apply_raw_key_template(df, import_key):
    """Lay a typed raw key's template cells over the one-row Rawfile copy
    add_to_vm falls back to, so the card starts on the platform's own
    export columns; a RULE cell fills only an empty slot."""
    template = vmc.raw_key_templates.get(import_key, {})
    for col, val in template.items():
        current = str(df[col][0]) if col in df.columns else ''
        current = '' if current == 'nan' else current
        if col == vmc.autodicord:
            val = val.format(order=current)
        elif col.startswith(utl.RULE_PREF) and current:
            continue
        df[col] = val
    return df


class ImportConfig(object):
    key = 'Key'
    config_file = vmc.apifile
    account_id = 'ID'
    filter = 'Filter'
    account_id_parent = 'ID Parent'
    account_id_pre = 'ID Pre'
    file_name = 'import_config.csv'
    name = 'name'
    file_path = utl.config_path

    def __init__(self, matrix=None, default_param_ic=None, base_path=None):
        self.matrix = matrix
        self.df = None
        self.matrix_df = None
        self.base_path = base_path
        self.default_param_ic = default_param_ic
        self.import_vm()
        if not self.default_param_ic:
            self.default_param_ic = self

    def import_vm(self):
        if not self.matrix:
            self.matrix = VendorMatrix(display_log=False)
        self.matrix_df = self.matrix.vm_col_check(self.matrix.read())
        self.df = self.read()

    def read(self):
        df = utl.import_read_csv(self.file_name, self.file_path)
        return df

    def get_default_params(self, import_key, default_param=False):
        if default_param:
            df = self.default_param_ic.df.copy()
        else:
            df = self.df.copy()
        params = df[df[self.key] == import_key].copy()
        params = params.reset_index(drop=True)
        params = params.to_dict(orient='index')
        if len(params) > 0:
            params = params[0]
        elif not default_param:
            logging.debug('Param not in vm, using default values.')
            params = self.get_default_params(import_key, default_param=True)
        return params

    @staticmethod
    def append_str_before_filetype(name, append_val):
        if str(name) == 'nan':
            return append_val
        name_list = name.split('.')
        new_name = '{}_{}'.format(name_list[0], append_val)
        if len(name_list) > 1:
            new_name = '{}.{}'.format(new_name, name_list[1])
        return new_name

    def get_new_name(self, search_col, search_val):
        file_list = sorted([x for x in self.matrix_df[search_col].unique()
                            if search_val in str(x)])
        if len(file_list) > 0:
            append_val = len(file_list)
            file_name = self.append_str_before_filetype(search_val, append_val)
        else:
            file_name = search_val
        return file_name

    @staticmethod
    def replace_name_tail(value, old_name, new_name):
        """Swaps a card's name only at the tail of a vendor key or file
        stem, where ``str.replace`` also rewrote the API type of
        ``API_Facebook_Facebook``."""
        value = '' if pd.isna(value) else str(value)
        stem, dot, ext = value.partition('.')
        if not old_name:
            stem = f'{stem}_{new_name}' if stem else new_name
        elif stem == old_name:
            stem = new_name
        elif stem.endswith(f'_{old_name}'):
            stem = f'{stem[:-len(old_name)]}{new_name}'
        return f'{stem}{dot}{ext}'

    def vendor_key_taken(self, vendor_key, own_idx=None):
        """Whether a row other than ``own_idx`` already holds the key."""
        if not vendor_key:
            return False
        rows = self.matrix_df[vmc.vendorkey] == vendor_key
        if own_idx is not None:
            rows &= self.matrix_df.index != own_idx
        return bool(rows.any())

    def rename_row_files(self, idx, old_name, new_name):
        """Renames the row's raw and dictionary file cells at the tail and
        moves each file that exists with it."""
        for col, folder in [(vmc.filename, utl.raw_path),
                            (vmc.filenamedict, utl.dict_path)]:
            if col not in self.matrix_df.columns:
                continue
            old_file = self.matrix_df.loc[idx, col]
            new_file = self.replace_name_tail(old_file, old_name, new_name)
            self.matrix_df.loc[idx, col] = new_file
            move_named_file(raw_file_path(old_file, folder),
                            raw_file_path(new_file, folder))

    @staticmethod
    def get_config_file_value(config_file, name, nest=None):
        """
        Reads one param from a config file, from the channel's nested
        section when it declares one.

        A file that has lost its section - flattened by hand, or copied
        from a channel that does not nest - is read from the root
        instead of raising, so the card still reports its account id
        and the next save nests it again.

        :param config_file:Loaded contents of the card's config file
        :param name:Config param to read, ignored when unnamed
        :param nest:Section holding the channel's params, if any
        :return:Value of the param, or '' when the file has none
        """
        section = None if pd.isna(nest) else config_file.get(nest)
        if isinstance(section, dict) and name in section:
            return section[name]
        return config_file[name] if name in config_file else ''

    @staticmethod
    def set_config_file_value(config_file, name, new_val, nest=None):
        """
        Writes one param into a config file, creating the channel's
        nested section when the file has none.

        A param the channel's import config does not name is written
        nowhere: a Key with no import_config row falls back to the raw
        file params, which would otherwise stamp an unnamed key into
        the config file it copies.

        :param config_file:Loaded contents of the card's config file
        :param name:Config param to write, ignored when unnamed
        :param new_val:Value to write
        :param nest:Section holding the channel's params, if any
        :return:The config file, changed in place
        """
        if not config_file:
            config_file = {}
        if pd.isna(name):
            return config_file
        if not pd.isna(nest):
            config_file.setdefault(nest, {})[name] = new_val
            config_file.pop(name, None)
        else:
            config_file[name] = new_val
        return config_file

    def load_file(self, file_name, file_library):
        file_name = os.path.join(self.file_path, file_name)
        if not os.path.exists(file_name):
            if self.base_path:
                file_name = os.path.join(self.base_path, 'processor', file_name)
                if not os.path.exists(file_name):
                    return None
            else:
                return None
        kwargs = {}
        if file_library == yaml:
            kwargs['Loader'] = yaml.FullLoader
        with open(file_name, 'r') as f:
            try:
                config_file = file_library.load(f, **kwargs)
            except json.decoder.JSONDecodeError as e:
                logging.warning('Error for {}: {}'.format(file_name, e))
                config_file = None
        return config_file

    def make_new_json(self, params, new_file, account_id, import_filter=None,
                      file_library=json):
        config_file = self.load_file(params[self.config_file], file_library)
        if not pd.isna(params[self.account_id_pre]):
            account_id = '{}{}'.format(params[self.account_id_pre], account_id)
        config_file = self.set_config_file_value(
            config_file=config_file, name=params[self.account_id],
            new_val=account_id, nest=params[self.account_id_parent])
        if not pd.isna(import_filter):
            config_file = self.set_config_file_value(
                config_file=config_file, name=params[self.filter],
                new_val=import_filter, nest=params[self.account_id_parent])
        new_file = os.path.join(self.file_path, new_file)
        with open(new_file, 'w') as f:
            file_library.dump(config_file, f)

    @staticmethod
    def set_config_file_lib(file_name):
        file_type = file_name.split('.')[1]
        if file_type == 'json':
            f_lib = json
        elif file_type == 'yaml':
            f_lib = yaml
        else:
            f_lib = json
        return f_lib

    def make_new_config(self, params, new_file, account_id, import_filter=None):
        """
        Makes a new json/yaml config file based on params and account_id

        :param params: The vm parameters for the data source
        :param new_file: New file name
        :param account_id: The account ID for the data source
        :param import_filter: The filter for the data source
        :return: Boolean whether the file was created
        """
        if self.config_file not in params:
            msg = '{} not in param could not make new config'.format(
                self.config_file)
            logging.warning(msg)
            return False
        f_lib = self.set_config_file_lib(params[self.config_file])
        self.make_new_json(params, new_file, account_id, import_filter, f_lib)
        return True

    def set_new_value(self, df, col_name, key_name):
        new_name = self.append_str_before_filetype(df[col_name][0], key_name)
        new_name = self.get_new_name(col_name, new_name)
        df[col_name] = new_name
        return df

    def get_default_vm_value(self, import_key, import_type,
                             default_param=False):
        if default_param:
            df = self.default_param_ic.matrix_df.copy()
        else:
            df = self.matrix_df.copy()
        original_keys = [import_key, '{}_{}'.format(import_type, import_key)]
        df = df[df[vmc.vendorkey].isin(original_keys)].copy()
        df = df.reset_index(drop=True)
        df = df.head(1)
        if df.empty and not default_param:
            df = self.get_default_vm_value(import_key, import_type, True)
        return df

    def add_to_vm(self, import_key, new_file, start_date, api_fields,
                  key_name='', import_type='API'):
        df = self.get_default_vm_value(import_key, import_type)
        if df.empty:
            logging.warning('No VM values using rawfile.')
            df = self.get_default_vm_value(vmc.api_raw_key, import_type)
            df[vmc.vendorkey] = import_key
            for col in [vmc.filename, vmc.filenamedict]:
                df[col] = df[col].str.replace(
                    vmc.api_raw_key.lower(), import_key.lower())
            df = apply_raw_key_template(df, import_key)
        for col in [vmc.vendorkey, vmc.filename, vmc.filenamedict,
                    vmc.filenameerror]:
            df = self.set_new_value(df, col, key_name)
        df[vmc.vendorkey] = '{}_{}'.format(import_type, df[vmc.vendorkey][0])
        df[vmc.apifile] = new_file
        df[vmc.startdate] = start_date
        if api_fields:
            df[vmc.apifields] = api_fields
        self.matrix_df = pd.concat(
            [self.matrix_df, df], ignore_index=True, sort=False)
        return df[vmc.vendorkey][0]

    def add_import_to_vm(self, import_key, account_id, import_filter=None,
                         start_date=None, api_fields=None, key_name=''):
        params = self.get_default_params(import_key)
        if not params:
            msg = 'Key {} not in config using raw file'.format(import_key)
            logging.warning(msg)
            params = self.get_default_params(vmc.api_raw_key)
            params[ImportConfig.key] = import_key
        search_name = self.append_str_before_filetype(
            params[self.config_file], key_name)
        file_name = self.get_new_name(search_col=vmc.apifile,
                                      search_val=search_name)
        if account_id or import_key in vmc.no_account_apis:
            self.make_new_config(params, file_name, account_id, import_filter)
        vk = self.add_to_vm(import_key, file_name, start_date, api_fields,
                            key_name)
        return vk

    @staticmethod
    def matching_import_dict(cur_import, import_dicts):
        """The posted card carrying ``cur_import``'s vendor key, or None."""
        vk = cur_import.get(vmc.vendorkey)
        if not vk:
            return None
        matches = [x for x in import_dicts if x.get(vmc.vendorkey) == vk]
        return matches[0] if matches else None

    def drop_import_row(self, cur_import):
        """Drops the matrix row of a card the page no longer posts."""
        key_name = cur_import.get(vmc.vendorkey) or (
            f'API_{cur_import[self.key]}_{cur_import[self.name]}')
        drop_idx = self.matrix_df.index[
            self.matrix_df[vmc.vendorkey] == key_name]
        if not drop_idx.empty:
            self.matrix_df = self.matrix_df.drop(drop_idx[0])

    def add_and_remove_from_vm(self, import_dicts, matrix=None):
        """Aligns the API rows with the posted cards: a changed row updates
        in place, a removed row drops, a new card adds. The key an update
        answers is written back into its card first, or the add pass
        misses the renamed row and grows a ``_1`` twin."""
        current_imports = self.get_current_imports(matrix=matrix)
        for cur_import in current_imports:
            if cur_import in import_dicts:
                continue
            import_dict = self.matching_import_dict(cur_import, import_dicts)
            if import_dict is None:
                self.drop_import_row(cur_import)
                continue
            import_dict[vmc.vendorkey] = self.update_import(
                import_dict, cur_import)
        self.add_imports_to_vm(import_dicts)

    def add_imports_to_vm(self, import_dicts):
        """Adds a row for every posted card the matrix has no row for and
        writes the matrix; a card whose key is already a row is skipped."""
        vks = []
        for import_dict in import_dicts:
            current_imports = self.get_current_imports(matrix=self.matrix)
            if import_dict in current_imports:
                continue
            if self.vendor_key_taken(import_dict.get(vmc.vendorkey)):
                logging.warning('%s is already in the vendormatrix, not '
                                'adding it again.', import_dict[vmc.vendorkey])
                continue
            import_key = import_dict[self.key]
            account_id = import_dict[self.account_id]
            import_filter = import_dict[self.filter]
            start_date = import_dict[vmc.startdate]
            api_fields = import_dict[vmc.apifields]
            key_name = import_dict[self.name]
            vk = self.add_import_to_vm(import_key, account_id, import_filter,
                                       start_date, api_fields, key_name)
            vks.append(vk)
        self.matrix.vm_df = self.matrix_df
        self.matrix.write()
        return vks

    def update_import(self, import_dict, old_import_dict):
        """Rewrites one matrix row from its card and returns the vendor key
        it carries afterwards: a rename moves the name at the tail of the
        key and file cells, and a name another row holds is refused."""
        old_vk = import_dict[vmc.vendorkey]
        up_idx = self.matrix_df.index[
            self.matrix_df[vmc.vendorkey] == old_vk][0]
        for col in [vmc.startdate, vmc.apifields]:
            utl.set_cell(self.matrix_df, up_idx, col, import_dict[col])
        new_vk = old_vk
        old_name = old_import_dict[self.name]
        new_name = import_dict[self.name]
        if new_name != old_name:
            new_vk = self.replace_name_tail(old_vk, old_name, new_name)
            if self.vendor_key_taken(new_vk, up_idx):
                logging.warning('%s is already in the vendormatrix; keeping '
                                'the name %s.', new_vk, old_name)
                new_vk = old_vk
            else:
                self.rename_row_files(up_idx, old_name, new_name)
                self.matrix_df.loc[up_idx, vmc.vendorkey] = new_vk
        file_name = self.matrix_df.loc[up_idx, vmc.apifile]
        if not ((import_dict[self.account_id] ==
                 old_import_dict[self.account_id]) and
                (import_dict[self.filter] == old_import_dict[self.filter])):
            params = self.get_default_params(import_dict[self.key])
            if (import_dict[self.account_id]
                    or import_dict[self.key] in vmc.no_account_apis):
                self.make_new_config(params, file_name,
                                     import_dict[self.account_id],
                                     import_dict[self.filter])
        return new_vk

    def get_datasource(self, api_key):
        df = self.matrix_df[self.matrix_df[vmc.vendorkey] == api_key].copy()
        df = df.reset_index(drop=True)
        df = df.iloc[0]
        return df

    def get_import_params(self, api_key, import_type):
        api_key_split = api_key.split('_')
        api_key_type = api_key_split[1]
        if len(api_key_split) > 2:
            api_key_name = api_key.split('{}{}_'.format(
                import_type, api_key_type))[1]
        else:
            api_key_name = ''
        def_params = self.get_default_params(api_key_type)
        params = self.get_datasource(api_key)
        account_id, filter_val = self.get_import_params_from_config_file(
            params=params, def_params=def_params)
        if pd.isna(params[vmc.apifields]):
            api_fields = ''
        else:
            api_fields = params[vmc.apifields]
        start_date = params[vmc.startdate]
        import_dict = {
            self.key: api_key_type,
            self.account_id: account_id,
            self.filter: filter_val,
            vmc.startdate: start_date,
            vmc.apifields: api_fields,
            self.name: api_key_name
        }
        return import_dict

    def get_import_params_from_config_file(self, params, def_params):
        f_lib = self.set_config_file_lib(params[self.config_file])
        config_file = self.load_file(params[self.config_file], f_lib)
        if not config_file or not def_params:
            return '', ''
        account_id = self.get_config_file_value(
            config_file, def_params[self.account_id],
            def_params[self.account_id_parent])
        if not pd.isna(def_params[self.account_id_pre]):
            account_id = account_id.replace(def_params[self.account_id_pre], '')
        if not pd.isna(def_params[self.filter]):
            filter_val = self.get_config_file_value(
                config_file, def_params[self.filter],
                def_params[self.account_id_parent])
        else:
            filter_val = ''
        return account_id, filter_val

    def get_current_imports(self, import_type='API_', matrix=None):
        if not matrix:
            self.import_vm()
        import_dicts = []
        api_keys = [x for x in self.matrix_df[vmc.vendorkey]
                    if x[:4] == import_type]
        for api_key in api_keys:
            import_dict = self.get_import_params(api_key, import_type)
            import_dict[vmc.vendorkey] = api_key
            import_dicts.append(import_dict)
        for cur_import in import_dicts:
            if not isinstance(cur_import[vmc.startdate], dt.date):
                if (str(cur_import[vmc.startdate]) == 'nan'
                        or not cur_import[vmc.startdate]):
                    cur_import[vmc.startdate] = None
                else:
                    start_date = utl.string_to_date(cur_import[vmc.startdate])
                    if isinstance(cur_import[vmc.startdate], str):
                        start_date = dt.datetime.today()
                    cur_import[vmc.startdate] = start_date.date()
        return import_dicts


def full_placement_creation(df, key, full_col, full_place_cols):
    logging.debug('Creating Full Placement Name')
    df[full_col] = ''
    df = utl.data_to_type(df, str_col=[x[2:] if x[:2] == '::' else x
                                       for x in full_place_cols])
    for idx, col in enumerate(full_place_cols):
        if col[:2] == '::':
            col = col[2:]
            if col in df.columns:
                df[col] = df[col].str.replace('_', '', regex=True)
        if col not in df:
            msg = '{} was not in {}.  It was not included in {}'.format(
                col, key, dctc.FPN)
            logging.warning(msg)
            msg = 'For reference column names are as follows: \n {}'.format(
                df.columns.values.tolist())
            logging.debug(msg)
            continue
        if idx == 0:
            df[full_col] = df[col]
        else:
            df[full_col] = (df[full_col] + '_' + df[col])
    return df


def combining_data(df, key, columns, **kwargs):
    logging.debug('Combining Data.')
    combine_cols = []
    float_cols = []
    for col in columns:
        if col in kwargs and kwargs[col] != ['nan']:
            combine_cols.append(col)
            if col in vmc.datafloatcol:
                float_cols.append(col)
                for item in kwargs[col]:
                    float_cols.append(item)
    if float_cols:
        df = utl.data_to_type(df, float_col=float_cols)
    for col in combine_cols:
        if col in df.columns and col not in kwargs[col]:
            df[col] = 0
        for item in kwargs[col]:
            if col == item:
                continue
            if item not in df:
                logging.warning('{} is not in {}.  It was not '
                                'put in {}'.format(item, key, col))
                continue
            if col not in df.columns:
                df[col] = 0
            if col in vmc.datafloatcol:
                df[col] = df[[col, item]].sum(axis=1)
            else:
                df[col] = df[item]
    for col in [x for x in columns if x not in combine_cols]:
        if col in df.columns or col == vmc.date:
            df[col] = 0
    return df


def ad_cost_calculation(df):
    """
    Calculates ad cost, reporting cost and verification cost from a df

    :param df: The df to apply the calculations
    :return: The df with the columns added and calculations made
    """
    if df.empty:
        return df
    cost_cols = [(vmc.AD_COST, dctc.AM, dctc.AR),
                 (vmc.REP_COST, dctc.RFM, dctc.RFR),
                 (vmc.VER_COST, dctc.VFM, dctc.VFR)]
    for cost_col, model_col, rate_col in cost_cols:
        for col in [cost_col, vmc.impressions, vmc.clicks, model_col, rate_col]:
            if col not in df:
                df[col] = 0
        calc_ser = (df[df[model_col].isin(cal.BUY_MODELS) &
                       df[rate_col] != 0].
                    apply(cal.net_cost, cost_col=cost_col,
                          bm_col=model_col, br_col=rate_col, axis=1))
        if not calc_ser.empty:
            df = utl.data_to_type(df, float_col=[cost_col])
            df.loc[calc_ser.index, cost_col] = calc_ser
    return df


class DataSource(object):
    def __init__(self, key, vm_rules, **ven_param):
        self.key = key
        self.vm_rules = vm_rules
        self.params = ven_param
        self.ic_params = None
        self.p = self.params
        self.df = pd.DataFrame()
        self.reach_rows = pd.Series(dtype=bool)
        for k in ven_param:
            setattr(self, k, ven_param[k])

    def get_active_metrics(self):
        active_metrics = {x: self.params[x] for x in self.params
                          if x in vmc.datacol and self.params[x] != ['nan']}
        return active_metrics

    def set_in_vendormatrix(self, col, new_value, matrix=None):
        if not matrix:
            matrix = VendorMatrix()
        index = matrix.vm_df[matrix.vm_df[vmc.vendorkey] == self.key].index[0]
        matrix.vm_df.loc[index, col] = new_value
        return matrix

    def add_new_rule(self, new_rule, matrix=None):
        last_val = max(self.vm_rules.keys())
        vm_rule = self.vm_rules[last_val]
        vm_rule = {x: vm_rule[x].replace(last_val, str(int(last_val) + 1))
                   for x in vm_rule}
        for col in vm_rule:
            self.set_in_vendormatrix(vm_rule[col], new_rule[col], matrix)
        return matrix

    def get_raw_df_before_transform(self, nrows=None):
        if vmc.filename not in self.p:
            return pd.DataFrame()
        df = utl.import_read_csv(self.p[vmc.filename], nrows=nrows)
        if df is None or df.empty:
            return df
        df = utl.add_header(df, self.p[vmc.header], self.p[vmc.firstrow])
        df = utl.first_last_adj(df, self.p[vmc.firstrow], self.p[vmc.lastrow])
        return df

    def get_raw_df(self, nrows=None, name_reach=True):
        """
        The card's raw rows after its transforms, with their full
        placement name.

        :param nrows: How many rows to read, None for all
        :param name_reach: Whether to name the reach rows, as the card
            is processed, or leave them as pulled
        :returns: df of the rows
        """
        df = self.get_raw_df_before_transform(nrows=nrows)
        if df is None or df.empty:
            return df
        delim_cols = self.get_delim_cols() \
            if 'StringReplaceAll' in str(self.p[vmc.transform]) else []
        df = df_transform(df, self.p[vmc.transform], [], delim_cols,
                          vendor_key=self.key)
        if name_reach and utl.reach_report_cols(df):
            df = utl.name_reach_rows(
                df, utl.card_placement(self.p, self.key))
        df = full_placement_creation(df, self.key, dctc.FPN,
                                     self.p[vmc.fullplacename])
        return df

    def get_raw_columns(self):
        if self.df.columns.empty:
            self.df = self.get_raw_df()
        return self.df.columns

    def get_dict_order_df(self, include_index=True, include_full_name=False):
        self.df = self.get_raw_df()
        if self.df.empty:
            return self.df
        dic = dct.Dict()
        rc = dct.RelationalConfig()
        rc.read(dctc.filename_rel_config)
        rc_auto_tuple = rc.get_auto_tuple()
        err = er.ErrorReport(self.df, dic, self.p[vmc.placement],
                             self.p[vmc.filenameerror])
        error = dic.split_error_df(err, self.p[vmc.autodicord],
                                   self.p[vmc.autodicplace],
                                   include_index=include_index,
                                   include_full_name=include_full_name)
        error = dic.translate_relation_cols(error, rc_auto_tuple,
                                            to_component=True,
                                            fix_bad_delim=False)
        return error

    def get_and_merge_dictionary(self, df):
        dic = dct.Dict(self.p[vmc.filenamedict], self.key, df)
        err = er.ErrorReport(df, dic, self.p[vmc.placement],
                             self.p[vmc.filenameerror])
        rc = dct.RelationalConfig()
        rc.read(dctc.filename_rel_config)
        rc_auto_tuple = rc.get_auto_tuple()
        dic.auto_functions(err=err, autodicord=self.p[vmc.autodicord],
                           placement=self.p[vmc.autodicplace],
                           rc_auto=rc_auto_tuple)
        df = dic.merge(df, dctc.FPN)
        return df

    def combine_data(self, df):
        """
        Moves float and date columns of data source to column names specified
        in vm while also converting type and applying rules.

        :param df: the raw df to act on
        :returns: the df with data under correct columns and types
        """
        df = combining_data(df, self.key, vmc.datadatecol, **self.p)
        df = utl.data_to_type(df, date_col=vmc.datadatecol)
        df = utl.apply_rules(df, self.vm_rules, utl.PRE, **self.p)
        if self.p[vmc.omit_plan] == 'MEDIAPLAN':
            float_cols = []
            for col in vmc.datafloatcol:
                self.p[col + vmc.planned_suffix] = self.p[col]
                float_cols.append(col + vmc.planned_suffix)
                self.p[col] = 0
        else:
            float_cols = vmc.datafloatcol
        df = combining_data(df, self.key, float_cols, **self.p)
        df = utl.data_to_type(df, float_cols, vmc.datadatecol)
        return df

    def remove_cols_and_make_calculations(self, df):
        df = utl.date_removal(df, vmc.date, self.p[vmc.startdate],
                              self.p[vmc.enddate])
        df = ad_cost_calculation(df)
        self.reach_rows = utl.reach_report_rows(df)
        df = utl.col_removal(df, self.key, self.p[vmc.dropcol])
        df = utl.apply_rules(df, self.vm_rules, utl.POST, **self.p)
        return df

    def drop_unused_reach(self, df):
        """
        Drops the rows of a reach report the card makes nothing of:
        those with no figure above zero in a column it maps to a metric
        or keeps past its dropped columns.  Such a row would process to
        a row of zeros that only the checks on delivery would read.  A
        row with delivery is never a report's, whatever its reach
        columns hold, as a transform may fill them with zeros.

        :param df: the raw df
        :returns: the df without those rows
        """
        cols = utl.reach_report_cols(df)
        if not cols:
            return df
        mapped = [x for col in vmc.datafloatcol for x in self.p.get(col, [])]
        kept = utl.col_removal(df.iloc[:0], self.key,
                               self.p.get(vmc.dropcol, []), warn=False)
        used = [x for x in cols if x in mapped or x in kept.columns]
        delivered = utl.reach_figures(
            df, [x for x in mapped if x not in cols]).gt(0).any(axis=1)
        reach = utl.reach_figures(df, cols).notna().any(axis=1) & ~delivered
        return df.loc[~reach | utl.reach_report_rows(df, used)]

    def import_data(self):
        self.df = self.get_raw_df()
        if self.df is not None and not self.df.empty:
            self.df = self.drop_unused_reach(self.df)
        if self.df is None or self.df.empty:
            return self.df
        self.df = self.get_and_merge_dictionary(self.df)
        self.df = self.combine_data(self.df)
        self.df = self.remove_cols_and_make_calculations(self.df)
        self.df[vmc.vendorkey] = self.key
        return self.df

    def add_import_config_params(self, import_type='API_', matrix=None,
                                 ic=None, current_imports=None):
        if not matrix:
            matrix = VendorMatrix()
        if not ic:
            ic = ImportConfig(matrix=matrix)
        if not current_imports:
            current_imports = ic.get_current_imports(matrix=matrix)
        for x in current_imports:
            name_part = [import_type, x[ImportConfig.key], x[ImportConfig.name]]
            vk_formats = ['{}{}_{}', '{}{}{}']
            possible_keys = [y.format(*name_part) for y in vk_formats]
            if self.key in possible_keys:
                self.ic_params = x
                return self.ic_params
        return None

    def write(self, df=None):
        utl.write_file(df, self.p[vmc.filename_true])

    def get_delim_cols(self):
        """
        Get list of column names that may be delimited/ combinations of other
        columns for the data source, including full placement name columns,
        placement column, and relational key columns.

        :returns: List of the names of potentially delimited columns
        """
        delim_cols = []
        delim_cols += [x.removeprefix('::') for x in self.p[vmc.fullplacename]]
        delim_cols.append(self.p[vmc.placement])
        rc = dct.RelationalConfig()
        rc.read(dctc.filename_rel_config)
        delim_cols += rc.key_list
        return list(set(delim_cols))


def import_plan_data(key, df, plan_omit_list, reach_rows=None, **kwargs):
    """
    Imports and cleans plan data.  A reach report's rows carry no spend
    to plan against and are often named above any one campaign, so they
    are left out of the check for planned spend that is missing.

    :param key: vendor key
    :param df: data frame with plan net data
    :param plan_omit_list: list with values to omit
    :param reach_rows: boolean series over df, True for a reach report's
        row, None to check every row
    :param kwargs: dictionary with keyword arguments
    """
    if df is None or df.empty:
        df = pd.DataFrame(columns=kwargs[vmc.fullplacename] + [vmc.vendorkey])
    start_date = set_start_date(df)
    df = df.loc[~df[vmc.vendorkey].isin(plan_omit_list)]
    if reach_rows is not None:
        df = df.loc[~reach_rows.reindex(df.index, fill_value=False)]
    plan_cols = [x for x in kwargs[vmc.fullplacename] if x in df.columns]
    missing_cols = [x for x in kwargs[vmc.fullplacename]
                    if x not in df.columns]
    if missing_cols:
        msg = 'Plan data for {} missing columns, continuing without: {}'
        logging.warning(msg.format(key, missing_cols))
    df = df.loc[:, plan_cols]
    df = full_placement_creation(df, key, dctc.FPN, kwargs[vmc.fullplacename])
    df = df.drop_duplicates()
    dic = dct.Dict(kwargs[vmc.filenamedict])
    df_fpn = pd.DataFrame(df[dctc.FPN])
    er.ErrorReport(df_fpn, dic, None, kwargs[vmc.filenameerror])
    merge_col = list(set(dic.data_dict.columns).intersection(df.columns))
    dic.data_dict = utl.data_to_type(dic.data_dict, str_col=merge_col)
    dic.data_dict = dic.data_dict.merge(df, on=merge_col, how='left')
    dic.apply_functions()
    dic.data_dict[vmc.date] = start_date
    dic.data_dict = utl.data_to_type(dic.data_dict, date_col=vmc.datadatecol)
    return dic.data_dict


def set_start_date(df):
    if not df.empty and vmc.date in df.columns:
        df[vmc.date] = pd.to_datetime(df[vmc.date])
        start_date = df[vmc.date].min()
    else:
        start_date = None
        logging.warning("The DataFrame is empty or 'Date' column is missing.")
    return start_date


def vm_update_rule_check(vm, vm_col):
    vm[vm_col] = vm[vm_col].astype('U')
    vm[vm_col] = np.where(
                vm[vm_col].str.contains('|'.join(['PRE::', 'POST::', 'nan'])),
                vm[vm_col],
                'POST::' + (vm[vm_col]).astype('U'))
    return vm


def df_transform(df, transform, skip_transforms=(), delim_cols=None,
                 vendor_key=None):
    """Apply transforms with optional source identity for raw translations."""
    if str(transform) == 'nan':
        return df
    split_transform = transform.split(':::')
    for t in split_transform:
        if t.split('::')[0] not in skip_transforms:
            df = df_single_transform(df, t, delim_cols, vendor_key)
    return df


def df_single_transform(df, transform, delim_cols=None, vendor_key=None):
    """Keep source identity out of the frame except during translation."""
    if str(transform) == 'nan':
        return df
    transform = transform.split('::')
    transform_type = transform[0]
    if transform_type == 'MixedDateColumn':
        mixed_col = transform[1]
        date_col = transform[2]
        if mixed_col not in df.columns:
            log.warning('Unable to execute {} transform. Column "{}" not '
                        'in datasource.'.format(transform_type, mixed_col))
            return df
        df[date_col] = df[mixed_col]
        df = utl.data_to_type(df, date_col=[date_col])
        df['temp'] = df[date_col]
        df[date_col] = df[date_col].fillna(method='ffill')
        df = df[df['temp'].isnull()].reset_index(drop=True)
        df.drop('temp', axis=1, inplace=True)
    elif transform_type == 'Pivot':
        pivot_col = transform[1]
        val_col = transform[2].split('|')
        if pivot_col not in df.columns:
            log.warning('Unable to execute {} transform. Column "{}" '
                        'not in datasource.'.format(transform_type, pivot_col))
            return df
        df = df.fillna(0)
        index_cols = [x for x in df.columns if x not in val_col + [pivot_col]]
        df = pd.pivot_table(df, index=index_cols, columns=[pivot_col],
                            aggfunc='sum')
        if len(val_col) != 1:
            df.columns = ['_'.join(str(y) for y in x) for x in df.columns]
        if type(df.columns) == pd.MultiIndex:
            df.columns = [' - '.join([str(y) for y in x]) for x in df.columns]
        df = df.reset_index()
    elif (transform_type == 'Merge' or transform_type == 'MergeReplace'
            or transform_type == 'MergeReplaceExclude'):
        merge_file = transform[1]
        if '.' in merge_file:
            merge_df = pd.read_csv(merge_file)
        else:
            matrix = VendorMatrix(display_log=False)
            matrix.sort_vendor_list()
            ven_param = matrix.vendor_set(merge_file)
            ds = DataSource(merge_file, matrix.vm_rules_dict, **ven_param)
            merge_df = ds.get_raw_df_before_transform()
            if not merge_df.empty and merge_df is not None:
                merge_df = df_transform(merge_df, ds.p[vmc.transform],
                                        skip_transforms=['Merge',
                                                         'MergeReplace',
                                                         'MergeReplaceExclude'],
                                        delim_cols=delim_cols,
                                        vendor_key=ds.key)
        if merge_df is None or merge_df.empty:
            logging.error('Unable to execute merge transform. Requested merge '
                          'source {} returned empty dataframe.'
                          .format(merge_file))
            return df
        merge_cols = transform[2:]
        left_merge = merge_cols[::2]
        right_merge_full = merge_cols[1::2]
        right_merge = [x.split('|')[0] for x in right_merge_full]
        dfs = {'left': {'cols': left_merge, 'df': df},
               'right': {'cols': right_merge, 'df': merge_df}}
        for side in dfs:
            col = dfs[side]['cols']
            cdf = dfs[side]['df']
            for c in col:
                if cdf[c].dtype == 'float64':
                    cdf[c] = cdf[c].fillna(0).astype('int')
                cdf[c] = cdf[c].astype('U')
                cdf[c] = cdf[c].str.strip('.0')
            cdf = full_placement_creation(cdf, 'None', 'merge-col', col)
            dfs[side]['df'] = cdf
        df = dfs['left']['df']
        merge_df = dfs['right']['df']
        if (transform_type == 'MergeReplace'
                or transform_type == 'MergeReplaceExclude'):
            for idx, col in enumerate(right_merge_full):
                cols = col.split('|')
                col_id = cols[0]
                col_name = cols[1]
                replace_col = left_merge[idx]
                ndf = merge_df[cols].drop_duplicates()
                ndf = ndf.set_index(col_id).to_dict(orient='dict')[col_name]
                if transform_type == 'MergeReplaceExclude':
                    mask = df[replace_col].astype('U').isin(ndf.keys())
                    df = df[mask].reset_index(drop=True)
                df[replace_col] = df[replace_col].astype('U').replace(ndf)
        else:
            filename = 'Merge-{}-{}.csv'.format(
                '-'.join(left_merge), '-'.join(right_merge))
            err = er.ErrorReport(df, merge_df, None, filename,
                                 merge_col=['merge-col', 'merge-col'])
            df = err.merge_df
            df = df.drop('_merge', axis=1)
    elif transform_type == 'DateSplit':
        start_date = transform[1]
        end_date = transform[2]
        if len(transform) == 4:
            exempt_col = transform[3].split('|')
        else:
            exempt_col = []
        df = utl.data_to_type(df, date_col=[end_date, start_date])
        df['days'] = (df[end_date] - df[start_date]).dt.days + 1
        n_cols = [x for x in df.columns if df[x].dtype in ['int64', 'float64']
                  and x not in exempt_col + ['days']]
        df[n_cols] = df[n_cols].div(df['days'], axis=0)
        df = df.loc[df.index.repeat(df['days'])]
        df[start_date] = (df.groupby(level=0)[start_date].transform(
            lambda x: pd.date_range(start=x.iat[0], periods=len(x))))
        df = df.drop('days', axis=1)
        df = df.reset_index(drop=True)  # type: pd.DataFrame
    elif transform_type == 'Stack':
        header_col_name = transform[1]
        hold_col_name = transform[2]
        if hold_col_name not in df.columns:
            log.warning('Unable to execute {} transform. Column "{}" '
                        'not in datasource.'.format(transform_type,
                                                    hold_col_name))
            return df
        df.columns = [df.columns[idx - 1] if 'Unnamed' in x else x
                      for idx, x in enumerate(df.columns)]
        hdf = pd.DataFrame(df[hold_col_name])
        ndf = pd.DataFrame()
        for x in set(y for y in df.columns if y != hold_col_name):
            tdf = df[x]
            tdf.columns = tdf.loc[0]
            tdf = tdf.iloc[1:]
            tdf[header_col_name] = x
            ndf = pd.concat([ndf, tdf])
        df = pd.concat([ndf, hdf], axis=1, join='inner')
        df = df.reset_index(drop=True)  # type: pd.DataFrame
    elif transform_type == 'Melt':
        header_col_name = transform[1]
        variable_cols = transform[2].split('|')
        missing_cols = [x for x in variable_cols if x not in df.columns]
        for col in missing_cols:
            df[col] = 0
        df = df.melt(id_vars=[x for x in df.columns if x not in variable_cols],
                     value_vars=[x for x in variable_cols if x in df.columns],
                     var_name='{}-variable'.format(header_col_name),
                     value_name='{}-value'.format(header_col_name))
        df = df.reset_index(drop=True)
    elif transform_type == 'CombineColumnsUnderscore':
        cols = transform[1].split('|')
        if cols[0] not in df.columns or cols[1] not in df.columns:
            log.warning('Unable to execute {} transform. Column "{}" or "{}" '
                        'not in datasource.'.format(transform_type, cols[0],
                                                    cols[1]))
            return df
        joined = df[cols[0]].astype(str) + '_' + df[cols[1]].astype(str)
        unnamed = (df[cols[0]].isna() & df[cols[1]].isna()
                   & utl.reach_report_rows(df))
        df[cols[0]] = joined.where(~unnamed)
        df.drop(cols[1], axis=1, inplace=True)
    elif transform_type == vmc.transform_raw_translate:
        tc = dct.DictTranslationConfig()
        tc.read(dctc.filename_tran_config)
        if vendor_key is None:
            df = tc.apply_translation_to_dict(df)
        else:
            original = df.get(vmc.vendorkey)
            df[vmc.vendorkey] = vendor_key
            df = tc.apply_translation_to_dict(df)
            if original is None:
                df = df.drop(columns=vmc.vendorkey)
            else:
                df[vmc.vendorkey] = original
    elif transform_type == 'AddColumn':
        if len(transform) < 3:
            logging.warning('Not formed correctly: {}'.format(transform))
            return df
        col_name = transform[1]
        col_val = transform[2]
        df[col_name] = col_val
    elif transform_type == 'FilterCol':
        if len(transform) < 3:
            logging.warning('Not formed correctly: {}'.format(transform))
            return df
        col_name = transform[1]
        col_val = transform[2]
        exclude_toggle = False
        if len(transform) > 3:
            if transform[3] == 'Exclude':
                exclude_toggle = True
        df = utl.filter_df_on_col(df, col_name, col_val, exclude_toggle)
    elif transform_type == 'CombineColumns':
        cols = transform[1].split('|')
        if cols[0] not in df.columns or cols[1] not in df.columns:
            log.warning('Unable to execute {} transform. Column "{}" or "{}" '
                        'not in datasource.'.format(transform_type, cols[0],
                                                    cols[1]))
            return df
        df[cols[0]] = df[cols[0]].combine_first(df[cols[1]])
        df.drop(cols[1], axis=1, inplace=True)
    elif transform_type == 'EqualReplace':
        col = transform[1]
        comp_cols = transform[2].split('|')
        replace_val = transform[3]
        comp_col = comp_cols[0]
        delimiter = comp_cols[1]
        idx = comp_cols[2]
        if col not in df.columns or comp_col not in df.columns:
            log.warning('Unable to execute {} transform. Column "{}" or "{}" '
                        'not in datasource.'.format(transform_type, col,
                                                    comp_col))
            return df
        comp = df[col].str.split(delimiter).str[int(idx)] == df[
            comp_col].astype('U')
        df[col] = np.where(comp, replace_val, df[col])
    elif transform_type == 'RenameCol':
        cols = transform[1:]
        replace_dict = {x.split('|')[0]: x.split('|')[1] for x in cols}
        df = df.rename(columns=replace_dict)
    elif transform_type == 'PercentDecode':
        cols = transform[1:]
        for col in cols:
            df[col] = df[col].map(
                lambda x: urllib.parse.unquote(
                    x, encoding='utf-8', errors='replace'))
    elif transform_type == 'PriceCalculate':
        count_suffix = ' Count'
        prefix_filter = 'Purchase - '
        prices = {}
        for pair in transform[1:]:
            if pair.count('|') != 1:
                log.warning('{}: ignoring "{}" (expected one "product|price" '
                            'pair).'.format(transform_type, pair))
                continue
            product, price = pair.split('|')
            product, price = product.strip().lower(), price.strip()
            if not price:
                continue
            price = pd.to_numeric(price, errors='coerce')
            if product and pd.notna(price):
                prices[product] = float(price)
            else:
                log.warning('{}: ignoring "{}" (invalid product or price).'
                            .format(transform_type, pair))
        purchase_count_cols = [c for c in df.columns
                               if str(c).startswith(prefix_filter)
                               and str(c).endswith(count_suffix)]
        revenue_cols = []
        for count_col in purchase_count_cols:
            product = count_col[:-len(count_suffix)]
            price = prices.get(product.lower())
            if price is None:
                continue
            revenue_col = product + ' Revenue'
            counts = pd.to_numeric(df[count_col], errors='coerce').fillna(0)
            df.insert(df.columns.get_loc(count_col) + 1, revenue_col,
                      (counts * price).round(2))
            revenue_cols.append(revenue_col)
        df['Revenue'] = (df[revenue_cols].sum(axis=1).round(2)
                         if revenue_cols else 0.0)
        df['Gamesight purchases'] = (
            df[purchase_count_cols].apply(pd.to_numeric, errors='coerce')
            .fillna(0).sum(axis=1) if purchase_count_cols else 0)
    elif transform_type == 'StringReplaceAll':
        # transform command format:
        #   transform_type::old_val::replace_val
        old_val = transform[1]
        replace_val = transform[2]
        target_cols = delim_cols if delim_cols else []
        for col in target_cols:
            if col not in df.columns:
                log.warning('{}: skipping target column "{}" (not in '
                            'datasource).'.format(transform_type, col))
                continue
            df[col] = df[col].astype(str).str.replace(old_val, replace_val,
                                                      regex=False)
    return df


def vm_update(old_path=utl.config_path, old_file='OldVendorMatrix.csv'):
    logging.info('Updating Vendor Matrix')
    shutil.copyfile(csv_full_file, os.path.join(old_path, old_file))
    ovm = utl.import_read_csv(filename=old_file, path=old_path)
    rules = [col for col in ovm.columns if 'RULE_' in col]
    rule_metrics = [col for col in ovm.columns if '_METRIC' in col]
    nvm = pd.DataFrame(columns=[vmc.vendorkey] + vmc.vmkeys)
    vm = pd.concat([nvm, ovm], sort=True)
    if 'FIRSTROWADJ' in vm.columns:
        vm[vmc.firstrow] = np.where(vm['FIRSTROWADJ'],
                                    vm[vmc.firstrow] + 1, vm[vmc.firstrow])
    if vmc.autodicplace not in ovm.columns:
        vm[vmc.autodicplace] = vmc.fullplacename
    vm = utl.col_removal(vm, 'vm',
                         ['FIRSTROWADJ', 'LASTROWADJ', 'AUTO DICTIONARY'],
                         warn=False)
    vm = vm.reindex([vmc.vendorkey] + vmc.vmkeys + rules, axis=1)
    for col in rule_metrics:
        vm = vm_update_rule_check(vm, col)
    vm = vm.fillna('')
    vm = vm.replace('nan', '')
    vm.to_csv(csv_full_file, index=False, encoding='utf-8')
