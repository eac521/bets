import pandas as pd
import numpy as np
import time
import re
from tqdm import tqdm
import requests
from itertools import permutations
import random
from requests.exceptions import HTTPError
import logging


logger = logging.getLogger(__name__)
from nba_api.stats.endpoints import (
	BoxScoreAdvancedV3, PlayByPlayV3, BoxScoreSummaryV2,
	LeagueDashTeamShotLocations, LeagueDashOppPtShot,
	LeagueDashPlayerShotLocations, PlayerGameLogs, TeamInfoCommon,
	leaguegamefinder, LeagueDashPtStats, PlayerIndex,
	CommonPlayerInfo, PlayerAwards, GameRotation, LeagueDashPlayerPtShot, ScheduleLeagueV2, BoxScoreSummaryV3
)
from nba_api.live.nba.endpoints import BoxScore
from .NBAbase import base
class etl(base):
	
	def __init__(self):
		super().__init__()


	def reload_player_log(self, game_dates, seasons, qtr=0):
		'''This output what is the entire df for plyrlogs, can then be inserted if needed
		Need to have a season to get the
		'''
		log = pd.DataFrame()
		adv = pd.DataFrame()
		shts = pd.DataFrame()
		rbs = pd.DataFrame()
		for season in seasons:
			reg = PlayerGameLogs(season_nullable=season).get_data_frames()[0]
			time.sleep(30)
			aTemp = PlayerGameLogs(season_nullable=season, measure_type_player_game_logs_nullable='Advanced').get_data_frames()[0]
			log = pd.concat([log, reg])
			adv = pd.concat([adv, aTemp])
        
		logrbs = log.merge(rbs, how='left', on=['PLAYER_ID', 'GAME_ID', 'TEAM_ID', 'GAME_DATE']).fillna(0)
		logRbsSht = logrbs.merge(shts, how='left', on=['TEAM_ID', 'PLAYER_ID', 'GAME_DATE'])
		advBskt = adv.merge(fbckt, how='left', on=['PLAYER_ID', 'GAME_ID'])
		final = logRbsSht.merge(advBskt, how='left', on=['PLAYER_ID', 'GAME_ID'])
		final['Starter'] = 0

		final.columns = ['player_id', 'team_id', 'game_id', 'game_date', 'min', 'ftm', 'fta', 'reb', 'ast', 'tov',
						 'stl', 'blk', 'blka', 'pf',
						 'pfd', 'pts', 'plus_minus', 'dd2', 'td3', 'oreb', 'oreb_contest', 'oreb_chances',
						 'oreb_chance_defer', 'avg_oreb_dist', 'dreb',
						 'dreb_contest', 'dreb_chances', 'dreb_chance_defer', 'avg_dreb_dist', 'ra_fgm', 'ra_fga',
						 'paint_fgm', 'paint_fga', 'mid_fgm',
						 'mid_fga', 'lc_fgm', 'lc_fga', 'rc_fgm', 'rc_fga', 'abv_fgm', 'abv_fga', 'offensiveRating',
						 'defensiveRating',
						 'usagePercentage', 'pace', 'possessions', 'team_first', 'game_first', 'Starter']

	def update_player_log(self, game_dates, seasons=None, insert=True, qtr=0):
		'''Pull in prior days game log information for each player.
        Will pull in the log, first basket, rebounds and shooting stats for each player, replacing that date's rows.
        Runs one date at a time (see build_player_log). seasons is no longer used.
        Inputs: list of game_dates
        Output: None, writes plyrLogs'''
		table = 'plyrLogs' if qtr == 0 else 'plyrQ{}Logs'.format(qtr)
		for game_date in sorted(set(game_dates)):
			final = self.build_player_log(game_date)
			with self.conn:
				self.conn.execute("DELETE FROM {} WHERE game_date = ?".format(table), (game_date,))
			self.insert_data(final, table)

	def build_player_log(self, game_date):
		'''Pulls every source for one date and returns rows shaped like plyrLogs (nothing is written).
		Always one date: the rebounding (LeagueDashPtStats) and shot-location (LeagueDashPlayerShotLocations) sources are
		dashboards that sum over their date range, so a multi-date call returns range totals, not per-game values.
		Sources: PlayerGameLogs (box score), PlayByPlayV3 (first baskets), LeagueDashPtStats (rebounding),
		BoxScoreAdvancedV3 (ratings, pace, starter), LeagueDashPlayerShotLocations (shot zones).
		Input: game date YYYY-MM-DD
		Output: DataFrame with plyrLogs columns
		'''
		game_dates = [game_date]
		log = self.get_logs(game_dates)
		time.sleep(np.random.randint(1, 15))
		bskt = self.get_first_buckets(game_dates)
		time.sleep(np.random.randint(1, 15))
		rbs = self.get_rebounds(game_dates)
		time.sleep(np.random.randint(1, 15))
		adv = self.get_advanced_box(game_dates)
		if adv.empty:
			logger.warning('No advanced box scores for {}, writing player logs without them'.format(', '.join(game_dates)))
			adv = pd.DataFrame(columns=['GAME_ID', 'PLAYER_ID', 'offensiveRating', 'defensiveRating', 'usagePercentage', 'pace', 'possessions', 'Starter']).astype({'GAME_ID': log.GAME_ID.dtype, 'PLAYER_ID': log.PLAYER_ID.dtype})
		time.sleep(np.random.randint(1, 15))
		shts = self.tracking_shot_spots(game_dates)
		logrbs = log.merge(rbs, how='left', on=['PLAYER_ID', 'GAME_ID', 'TEAM_ID', 'GAME_DATE']).fillna(0)
		logRbsSht = logrbs.merge(shts.drop(columns='TEAM_ID'), how='left', on=['PLAYER_ID', 'GAME_DATE'])  # not on team: the dashboard can list a traded player under his later team
		final = logRbsSht.merge(adv, how='left', on=['PLAYER_ID', 'GAME_ID']).merge(bskt, how='left', on=['PLAYER_ID', 'GAME_ID'])
		final.columns = ['player_id', 'team_id', 'game_id', 'game_date', 'min', 'ftm', 'fta', 'reb', 'ast', 'tov',
						 'stl', 'blk', 'blka', 'pf',
						 'pfd', 'pts', 'plus_minus', 'dd2', 'td3', 'oreb', 'oreb_contest', 'oreb_chances',
						 'oreb_chance_defer', 'avg_oreb_dist', 'dreb',
						 'dreb_contest', 'dreb_chances', 'dreb_chance_defer', 'avg_dreb_dist', 'ra_fgm', 'ra_fga',
						 'paint_fgm', 'paint_fga', 'mid_fgm',
						 'mid_fga', 'lc_fgm', 'lc_fga', 'rc_fgm', 'rc_fga', 'abv_fgm', 'abv_fga', 'offensiveRating',
						 'defensiveRating',
						 'usagePercentage', 'pace', 'possessions', 'Starter', 'team_first', 'game_first']
		final = final.filter(pd.read_sql('select * from plyrLogs limit 1', self.conn).columns.values)
		return final

	def fill_player_log(self, season, end=None):
		'''Fills plyrLogs with every regular-season player-game that is missing, one date at a time.
		Works for a whole season (empty table) or a repair (a few missing games). Never overwrites a played row.
		1. One PlayerGameLogs call lists every player-game played in the season before end (default today).
		2. Deletes that season's past placeholder rows (min IS NULL, game_date before end). The daily load replaces a
		   date's placeholders with real rows, so any left are stale schedule rows from a roster change (the old
		   trade_update deleted played games and added the new team's schedule).
		3. For each date with a missing player-game, builds the date from every source and inserts only the missing rows.
		Stop and re-run at any time: finished dates have nothing missing. Rebuild the derived tables afterward
		(the morning pipeline does).
		Inputs: season YYYY-YY, optional end date YYYY-MM-DD (exclusive)
		Output: DataFrame of the player-games still missing (empty when complete)
		'''
		end = end or time.strftime('%Y-%m-%d')
		prefix = '002{}%'.format(season[2:4])
		played = PlayerGameLogs(season_nullable=season, season_type_nullable='Regular Season', league_id_nullable='00',
			timeout=60).get_data_frames()[0][['PLAYER_ID', 'GAME_ID', 'GAME_DATE']]
		played = played.assign(player_id=played.PLAYER_ID.astype(str), game_id=played.GAME_ID.astype(str),
			game_date=played.GAME_DATE.str[:10])[['player_id', 'game_id', 'game_date']]
		played = played[played.game_id.str.startswith('002') & (played.game_date < end)]
		with self.conn:
			gone = self.conn.execute("DELETE FROM plyrLogs WHERE game_id LIKE ? AND min IS NULL AND game_date < ?",
				(prefix, end)).rowcount
		logger.info('{}: removed {:,} stale placeholder rows'.format(season, gone))
		def still_missing():
			have = pd.read_sql("SELECT player_id, game_id FROM plyrLogs WHERE game_id LIKE ? AND min > 0", self.conn, params=[prefix])
			m = played.merge(have.astype(str), how='left', on=['player_id', 'game_id'], indicator=True)
			return m[m._merge == 'left_only'].drop(columns='_merge')
		missing = still_missing()
		logger.info('{}: {:,} player-games missing over {:,} dates'.format(season, len(missing), missing.game_date.nunique()))
		for game_date in tqdm(sorted(missing.game_date.unique())):
			need = missing[missing.game_date == game_date][['player_id', 'game_id']]
			final = self.build_player_log(game_date)
			final = final.astype({'player_id': str, 'game_id': str}).merge(need, on=['player_id', 'game_id'])
			self.insert_data(final, 'plyrLogs', verbose=False)
			logger.info('{}: added {} of {} missing player-games'.format(game_date, len(final), len(need)))
			time.sleep(np.random.randint(5, 15))
		left = still_missing()
		logger.info('{}: {:,} player-games still missing'.format(season, len(left)))
		return left

	def update_period_log(self, seasons, qtr=1):
		'''Fills plyrQ{qtr}Logs with one quarter's player box scores from PlayerGameLogs (period_nullable=qtr).
		One call per season returns every player-game, so a season takes seconds, not a per-game crawl.
		Regular season only. Skips player-games already in the table, so it can be re-run at any time.
		Only the base box score columns are filled; the tracking, rebound, advanced and first-basket columns stay null.
		Inputs: list of seasons formatted YYYY-YY, quarter number
		'''
		table = 'plyrQ{}Logs'.format(qtr)
		cols = [c[1] for c in self.conn.execute('pragma table_info({})'.format(table))]
		have = pd.read_sql('select player_id, game_id from {}'.format(table), self.conn)
		logCols = ['PLAYER_ID', 'TEAM_ID', 'GAME_ID', 'GAME_DATE', 'MIN', 'FTM', 'FTA', 'REB', 'AST', 'TOV',
			'STL', 'BLK', 'BLKA', 'PF', 'PFD', 'PTS', 'PLUS_MINUS', 'DD2', 'TD3']
		for season in seasons:
			log = PlayerGameLogs(season_nullable=season, period_nullable=qtr, season_type_nullable='Regular Season',
				league_id_nullable='00', timeout=60).get_data_frames()[0][logCols]
			log.columns = [c.lower() for c in logCols]
			log = log.astype({'player_id': str, 'team_id': str, 'game_id': str})
			log['game_date'] = log.game_date.str[:10]
			log = log[log.game_id.str.startswith('002')]
			new = log.merge(have, how='left', on=['player_id', 'game_id'], indicator=True)
			new = new[new._merge == 'left_only'].drop(columns='_merge').reindex(columns=cols)
			self.insert_data(new, table)
			logger.info('{} {}: {:,} new player-games over {:,} games'.format(table, season, len(new), new.game_id.nunique()))
			time.sleep(np.random.randint(5, 15))

	def find_gaps(self, start, end):
		'''Scheduled regular-season games between start and end (YYYY-MM-DD, inclusive) and which loads they're missing.
		A game is scheduled when plyrLogs has its placeholder rows; box = any player logged minutes, team = in teamLog,
		q1 = in plyrQ1Logs. Output: DataFrame with d, game_id, box, team, q1 (1 = loaded, 0 = missing).
		'''
		return pd.read_sql("""
			SELECT date(p.game_date) AS d, p.game_id,
			       COALESCE(MAX(p.min > 0), 0) AS box,
			       MAX(t.game_id IS NOT NULL) AS team,
			       MAX(q.game_id IS NOT NULL) AS q1
			FROM plyrLogs p
			LEFT JOIN (SELECT DISTINCT game_id FROM teamLog) t ON t.game_id = p.game_id
			LEFT JOIN (SELECT DISTINCT game_id FROM plyrQ1Logs) q ON q.game_id = p.game_id
			WHERE date(p.game_date) BETWEEN ? AND ? AND p.game_id LIKE '002%'
			GROUP BY 1, 2
			ORDER BY 1, 2""", self.conn, params=[start, end])

	def find_tracking_gaps(self, start, end):
		'''Dates between start and end with box scores loaded but no playerTracking rows, or with one endpoint's columns
		(drives, pull-up, catch-shoot, passing, open shots, touches) blank for every player (tracking often lags the box score).'''
		return pd.read_sql("""
			SELECT DISTINCT date(game_date) AS d FROM plyrLogs
			WHERE date(game_date) BETWEEN ? AND ? AND game_id LIKE '002%' AND min > 0
			  AND date(game_date) NOT IN (SELECT date(game_date) FROM playerTracking WHERE date(game_date) BETWEEN ? AND ?
			                              GROUP BY 1
			                              HAVING COUNT(drive_fga) > 0 AND COUNT(pullup_fg3a) > 0 AND COUNT(catchshoot_fg3a) > 0
			                                 AND COUNT(passes) > 0 AND COUNT(Wide_Open_FG3A) > 0 AND COUNT(touches) > 0)
			ORDER BY 1""", self.conn, params=[start, end, start, end]).d.tolist()

	def find_shots_allowed_gaps(self, start, end):
		'''Dates between start and end where a team's shot zones are loaded but its wide-open / open shots allowed are missing
		(the tracking feed often posts hours after the box score).'''
		return pd.read_sql("""
			SELECT DISTINCT date(game_date) AS d FROM shotsAllowed
			WHERE date(game_date) BETWEEN ? AND ? AND game_id LIKE '002%'
			  AND (wide_fg3a IS NULL OR open_fg3a IS NULL) AND COALESCE(ra_fga, 0) + COALESCE(abv_fga, 0) > 0
			ORDER BY 1""", self.conn, params=[start, end]).d.tolist()

	def update_teamLog(self,game_ids):
		df = self.get_summary(game_ids)
		strD = ','.join(["'{}'".format(d) for d in df.game_id.unique()])
		if (pd.read_sql("select count(*) as ct  from teamLog where game_id in ({})".format(strD),self.conn).sum()>0).all():
			self.conn.execute("DELETE FROM teamLog where game_id in ({})".format(strD))
			self.conn.commit()
		
		self.insert_data(df,'teamLog')

	def update_shots_allowed(self,game_dates):
		'''Pull in prior day's data for team's shot types allowed. 
		Will need the data and will use the get_opp_dribble_shots and get_opp_op_shot,
		merge them and insert the new data in the database
		Inputs: game dates as a list
		Output: A message stating that the shots allowed data in the database has been updated.
		'''
		strD = ','.join(["'{}'".format(d) for d in game_dates])
		sqlOrd = ['TEAM_ID', 'GAME_DATE', 'GAME_ID', 'Restricted_Area_OPP_FGM', 'Restricted_Area_OPP_FGA',
			'In_The_Paint_(Non_RA)_OPP_FGM', 'In_The_Paint_(Non_RA)_OPP_FGA',
			'Mid_Range_OPP_FGM', 'Mid_Range_OPP_FGA', 'Left_Corner_3_OPP_FGM',
			'Left_Corner_3_OPP_FGA', 'Right_Corner_3_OPP_FGM',
			'Right_Corner_3_OPP_FGA', 'Above_the_Break_3_OPP_FGM',
			'Above_the_Break_3_OPP_FGA', 'Corner_3_OPP_FGM', 'Corner_3_OPP_FGA', 'WIDEOPEN_FG2M', 'WIDEOPEN_FG2A',
			'WIDEOPEN_FG3M', 'WIDEOPEN_FG3A', 'OPEN_FG2M', 'OPEN_FG2A', 'OPEN_FG3M', 'OPEN_FG3A',
		]
		games = self.get_games(min(game_dates),max(game_dates))
		#drb = self.get_opp_dribble_shot(game_dates)
		#print('Completed dribble data')
		spots = self.get_opp_shot_spot(game_dates)
		op = self.get_open_shot_allowed(game_dates)
		#sht = spots.merge(drb,how='left',on=['GAME_DATE','TEAM_ID'])
		if len(op) != 0:
			final = spots.merge(op,how='left',on=['GAME_DATE','TEAM_ID'])
			final = final.merge(games,how='left', on=['GAME_DATE','TEAM_ID'])
		else:
			final = spots.merge(games,how='left', on=['GAME_DATE','TEAM_ID'])
		for col in sqlOrd:
			if col not in final.columns:
				final[col] = np.nan
		final = final.filter(sqlOrd)

		if (pd.read_sql("select count(*) as ct  from shotsAllowed where game_date in ({})".format(strD),self.conn).sum()>0).all():
			self.conn.execute("DELETE FROM shotsAllowed where game_date in ({})".format(strD))
			self.conn.commit()
		self.insert_data(final,'shotsAllowed')

	def get_roster(self,seasons):
		'''Expected Input: a list of seasons formatted as YYYY-YY
		Returns: A DataFrame that has the first and last game played for the player on each team they played that season
		'''
		df = pd.DataFrame()
		for season in seasons:
			log = PlayerGameLogs(season_nullable=season).get_data_frames()[0]
			roster = log.groupby(['TEAM_ID', 'SEASON_YEAR', 'PLAYER_ID', ]).GAME_DATE.agg(
				firstGame=min, lastGame=max).reset_index()
			df = pd.concat([roster, df])
		df['firstGame'] = [x[:x.find('T')]  for x in df.firstGame]
		df['lastGame'] = [x[:x.find('T')]  for x in df.lastGame]
		return df

	def get_rebounds(self,game_dates,qtr=0):
		'''
		Get rebounding information at the player level
		Inputs: list of game dates you are running for
		Output: DataFrame with rebounding related columns
		'''
		print('started rebounds at {}'.format(time.strftime('%H:%M')))
		minDate,maxDate = min(game_dates),max(game_dates)
		games = self.get_games(minDate,maxDate)
		rbsCols = ['PLAYER_ID','TEAM_ID','OREB','OREB_CONTEST','OREB_CHANCES','OREB_CHANCE_DEFER','AVG_OREB_DIST',
			'DREB','DREB_CONTEST','DREB_CHANCES','DREB_CHANCE_DEFER','AVG_DREB_DIST']
		rbs = LeagueDashPtStats(pt_measure_type='Rebounding',player_or_team='Player',
			date_from_nullable = minDate,
			date_to_nullable = maxDate,timeout=60
		).get_data_frames()[0][rbsCols]
		final = rbs.merge(games ,how='left',on=['TEAM_ID'])
		
		print('ended rebounds at {}'.format(time.strftime('%H:%M')))
		return final

	def get_logs(self,game_dates,seasons=None,qtr=0):
		'''Expected Input: a list of seasons formatted as YYYY-YY
		Returns: A DataFrame that has each game played by that player and the team, will be used as a base for our gamestats
		'''
		print('started player logs at {}'.format(time.strftime('%H:%M')))
		logCols = ['PLAYER_ID','TEAM_ID','GAME_ID','GAME_DATE','MIN','FTM','FTA','REB',
			'AST','TOV','STL','BLK','BLKA','PF','PFD','PTS','PLUS_MINUS', 'DD2','TD3']
		final = pd.DataFrame()
		minDate = min(game_dates)
		maxDate = max(game_dates)
		minD = pd.to_datetime(minDate)
		maxD = pd.to_datetime(maxDate)
		if seasons is not None:
			for season in seasons:
				seasonLog = PlayerGameLogs(season_nullable = season,period_nullable=qtr).get_data_frames()[0][logCols]
				seasonLog = seasonLog.filter(logCols)
				seasonLog.GAME_DATE = seasonLog.GAME_DATE.apply(lambda x: x[:10])
				final = pd.concat([final,seasonLog])
		else:
			season = '{}-{}'.format(minD.year,str(minD.year+1)[-2:]) if minD.month>=10 else '{}-{}'.format(minD.year-1,str(minD.year)[-2:])
			seasonLog = PlayerGameLogs(date_from_nullable = minD.strftime('%m/%d/%Y'),
				date_to_nullable = maxD.strftime('%m/%d/%Y'),
				season_nullable = season, period_nullable = qtr,league_id_nullable='00'
									   ,timeout=60).get_data_frames()[0][logCols]
			seasonLog = seasonLog.filter(logCols)
			seasonLog.GAME_DATE = seasonLog.GAME_DATE.apply(lambda x: x[:10])
			seasonLog = seasonLog[seasonLog.GAME_DATE.isin(game_dates)]
			return seasonLog

	def get_schedule(self,season):
		'''No Built in functionality to pull upcoming season, this will get upcoming games
		Inputs: Season as YYYY-YY
		Output: Dataframe with columns game_date, game_id, team_id,home
		'''
		sDate = season[:4]
		startDate = '{}-10-19'.format(sDate)
		s = ScheduleLeagueV2(season=season).get_data_frames()[0]
		s['game_date'] = pd.to_datetime(s.gameDate).dt.strftime('%Y-%m-%d')
		# regular-season games only (gameId 002...); Cup knockout slots have no team until the matchups are set
		s = s[(s.gameId.astype(str).str[:3] == '002') & (s.game_date > startDate)]
		h = s[s.homeTeam_teamId > 0][['game_date', 'gameId', 'homeTeam_teamId', 'gameDateTimeEst']].assign(home=1)
		a = s[s.awayTeam_teamId > 0][['game_date', 'gameId', 'awayTeam_teamId', 'gameDateTimeEst']].assign(home=0)
		h.columns = a.columns = ['game_date', 'game_id', 'team_id', 'tip_et', 'home']
		df = pd.concat([h, a], ignore_index=True)
		df['team_id'] = df.team_id.astype(int).astype(str)
		df['tip_et'] = pd.to_datetime(df.tip_et.astype(str).str.rstrip('Z'))  # ET wall-clock time; the API labels it Z
		df['season'] = season
		return df

	def get_opp_shot_spot(self, game_dates):
		'''get the type of shots (ranges) that a team allows, will also get the number of wide-open and open 2 and 3pt looks a team allows.  This needs to be done day-by-day as the granularity is only by team, so we can not get game-by-game information.
        Inputs: needs a list of game dates
        output: DataFrame containing each game and the number of open 2pt/3pt shots, number of wide open 2pt/3pt shots and the shot distribution by ranges
        '''
		# team defense shooting
		final = pd.DataFrame()
		for ct, date in enumerate(tqdm(game_dates)):
			d = pd.to_datetime(date)
			season = '{}-{}'.format(d.year, str(d.year + 1)[-2:]) if d.month >= 10 else '{}-{}'.format(d.year - 1,
																									   str(d.year)[-2:])
			oppShots = LeagueDashTeamShotLocations(measure_type_simple='Opponent',
												   date_from_nullable=date,
												   date_to_nullable=date,
												   season=season,timeout=60
												   ).get_data_frames()[0]
			oppShots.columns = ['{}_{}'.format(re.sub(' |-', '_', a), b) if a != '' else b for a, b in oppShots.columns]
			oppShots = oppShots.filter([col for col in oppShots.columns if re.search('_PCT$|NAME', col) == None])
			oppShots['GAME_DATE'] = date
			final = pd.concat([oppShots, final])
			time.sleep(np.random.choice(range(4, 10)))
		return final

	def get_opp_dribble_shot(self, game_dates):
		'''will be used to create shots allowed by team
        Input(s): list of game dates
        Output  : dataframe at the the level of each team game, will have columns for each area for each dribble type 0,1,2,3-6 and 7+ dribbles
        '''
		drib = ['0 Dribbles', '1 Dribble', '2 Dribbles', '3-6 Dribbles', '7+ Dribbles']
		final = pd.DataFrame()
		for ct, date in enumerate(tqdm(game_dates)):
			d = pd.to_datetime(date)
			season = '{}-{}'.format(d.year, str(d.year + 1)[-2:]) if d.month >= 10 else '{}-{}'.format(d.year - 1,
																									   str(d.year)[-2:])
			drb = pd.DataFrame()
			for dribbleCount in drib:
				drbShots = LeagueDashOppPtShot(date_from_nullable=date,
											   date_to_nullable=date,
											   season=season,
											   dribble_range_nullable=dribbleCount
											   ,timeout=60).get_data_frames()[0]
				df = drbShots.filter([col for col in drbShots.columns if re.search('[2-3][A|M]$|ID$', col) != None])
				df.columns = [
					'{}_{}'.format(dribbleCount.replace(' ', '_'), col) if re.search('ID$', col) == None else col for
					col in df.columns]
				drb = pd.concat([drb, df])
				drb['GAME_DATE'] = date
			drb = drb.groupby(['TEAM_ID', 'GAME_DATE']).sum().reset_index()
			final = pd.concat([final, drb])
			if len(final) ==0:
				print('Missing dribble data for {}'.format(date))
		return final

	def get_plyr_drb_shots(self,game_dates,addSleep=False):
		'''will be used to create shots allowed by team
		Input(s): list of game dates
		Output  : dataframe at the the level of each team game, will have columns for each area for each dribble type 0,1,2,3-6 and 7+ dribbles 
		'''
		drib = ['0 Dribbles','1 Dribble','2 Dribbles','3-6 Dribbles','7+ Dribbles']
		final = pd.DataFrame()
		for ct,date in enumerate(tqdm(game_dates)):
			d = pd.to_datetime(date)
			season = self.derive_season(date)
			drb = pd.DataFrame()
			for dribbleCount in drib:
				drbShots = LeagueDashPlayerPtShot(date_from_nullable = date,
					date_to_nullable = date,
					season=season,
					dribble_range_nullable=dribbleCount
					,timeout=60).get_data_frames()[0]
				time.sleep(np.random.randint(2,8))
				df = drbShots.filter([col for col in drbShots.columns if re.search('[2-3][A|M]$|ID$',col)!=None])
				df.columns = ['{}_{}'.format(dribbleCount.replace(' ','_'),col) if re.search('ID$',col)==None else col for col in df.columns]
				drb = pd.concat([drb,df])
				drb['GAME_DATE'] = date
			drb = drb.groupby(['PLAYER_ID','GAME_DATE','PLAYER_LAST_TEAM_ID']).sum().reset_index()
			final = pd.concat([final,drb])
			if np.random.randint(0,100) % 6 == 0:
				time.sleep(np.random.randint(25,95))
		return final




	def tracking_shot_spots(self,game_dates,qtr=0):
		'''Expected Input: list of Dates of the game being played
		Returns: a dataframe containing the player id, game date and their shot attempts and makes from each designated area
		'''
		final = pd.DataFrame()
		print('start player shots at {}'.format(time.strftime('%H:%M')))
		for date in tqdm(game_dates):
			season = self.derive_season(date)
			sht = LeagueDashPlayerShotLocations(date_from_nullable = date,
				date_to_nullable = date,
				season=season,period = qtr,timeout=60).get_data_frames()[0]
			df = self.clean_shotcolumns(sht)
			df['GAME_DATE'] = date
			final = pd.concat([final,df])
			time.sleep(np.random.choice(range(1,5)))
			if np.random.randint(0,100) % 5 == 0:
				time.sleep(np.random.choice(range(7,37)))
		print('completed player shots at {}'.format(time.strftime('%H:%M')))
		return final

	def get_advanced_box(self,game_dates,qtr=None):
		'''will get the pace, possesions, off/def rating and usage
		Inputs: will need a list of dates
		output: dataframe at the player/game level
		'''
		print('starting advanced box at {}'.format(time.strftime('%H:%M')))
		advcols = ['GAME_ID','PLAYER_ID','offensiveRating','defensiveRating','usagePercentage','pace','possessions']
		games = self.get_games(min(game_dates),max(game_dates))
		if ~(pd.Series(game_dates).is_monotonic_increasing) & ~(pd.Series(game_dates).is_monotonic_decreasing):
			games = games[games.GAME_DATE.isin(game_dates)]   
		df = pd.DataFrame() 
		for gid in tqdm(games.GAME_ID.unique()):
			if qtr is None:
				advbox = BoxScoreAdvancedV3(gid,timeout=60).get_data_frames()[0].rename(columns={'gameId':'GAME_ID','personId':'PLAYER_ID'})
			else:
				advbox = BoxScoreAdvancedV3(gid,
				start_period=qtr,end_period=qtr,timeout=60).get_data_frames()[0].rename(columns={'gameId':'GAME_ID','personId':'PLAYER_ID'})
			advbox['Starter'] = np.where(advbox['position'].fillna('').str.strip() != '', 1, 0)
			advbox = advbox.filter(advcols + ['Starter'])
			advbox.drop(advbox[advbox.possessions==0].index,inplace=True)
			df = pd.concat([df,advbox])
			time.sleep(np.random.choice(range(1,5)))
		print('completed adv box at {}'.format(time.strftime('%H:%M')))
		return df

	def get_games(self,minDate,maxDate,add_season=False):
		'''Get a dataframe containing the game date, game_id and team_id, will get two rows for each game, one for each team.
		Input(s): minDate is the start date, maxDate is the end date, these dates are inclusive
		output: DataFrame with columns: GAME_DATE, TEAM_ID, GAME_ID
		'''
		
		gamefinder = leaguegamefinder.LeagueGameFinder(league_id_nullable = '00',
			date_from_nullable = pd.to_datetime(minDate).strftime('%m/%d/%Y'),
			date_to_nullable = pd.to_datetime(maxDate).strftime('%m/%d/%Y'),
			season_type_nullable = 'Regular Season',timeout=60
		)
		games = gamefinder.get_data_frames()[0][['GAME_DATE','TEAM_ID','GAME_ID']]
		if add_season == False:
			return games
		else:
			games['season'] =   [self.derive_season(x) for x in games.GAME_DATE]
			return games


	def create_opp_games(self,game_dates):
		games = self.get_games(min(game_dates), max(game_dates))
		df = pd.DataFrame(columns=['GAME_ID','GAME_DATE' ,'TEAM_ID', 'OPP_ID'])
		for gid in games.GAME_ID.unique():
			perms = list(permutations(games[games.GAME_ID == gid].TEAM_ID.unique()))
			for p in perms:
				df.loc[len(df)] = [gid,games[games.GAME_ID==gid].GAME_DATE.values[0]] + list(p)
		return df

	def get_open_player_shots(self,game_dates):
		openness = {'6+ Feet - Wide Open': 'Wide_Open', '4-6 Feet - Open': 'Open', '2-4 Feet - Tight': 'Tight', '0-2 Feet - Very Tight': 'Very_Tight'}
		l = []
		for date in game_dates:
			season = self.derive_season(date)
			for op, label in openness.items():
				temp = LeagueDashPlayerPtShot(date_from_nullable=date,
												date_to_nullable=date,
												season=season,
												close_def_dist_range_nullable=op
												, timeout=60).get_data_frames()[0]
				time.sleep(np.random.randint(2, 8))
				df = temp.filter([col for col in temp.columns if re.search('[2-3][A|M]$|ID$', col) != None])
				df.columns = ['{}_{}'.format(label, col) if re.search('ID$', col) == None else col for col in df.columns]  # matches playerTracking
				df['GAME_DATE'] = date
				l.append(df)
		final = pd.concat(l)
		final = final.groupby(['PLAYER_ID', 'GAME_DATE']).sum().reset_index().drop(['PLAYER_LAST_TEAM_ID'], axis=1)
		return final
		

	def get_open_shot_allowed(self,game_dates):
		'''get the type of shots (ranges) that a team allows, will also get the number of wide-open and open 2 and 3pt looks a team allows.  This needs to be done day-by-day as the granularity is only by team, so we can not get game-by-game information.
		Inputs: needs a list of game dates
		output: DataFrame containing each game and the number of open 2pt/3pt shots, number of wide open 2pt/3pt shots and the shot distribution by ranges
		'''

		games = []
		for ct, date in enumerate(tqdm(game_dates)):
			try:
				d = pd.to_datetime(date)
				season = self.derive_season(d)
				wide = LeagueDashOppPtShot(date_from_nullable=date,
					date_to_nullable=date, season=season,
					close_def_dist_range_nullable='6+ Feet - Wide Open',timeout=60).get_data_frames()[0]
				wide = wide.filter([col for col in wide.columns if (re.search('_FREQUENCY$|PCT$|^G|FGM|FGA', col) == None) &
					(wide[col].dtype != object)])
				wide.columns = [col if re.search('FG', col) == None else 'WIDEOPEN_{}'.format(col) for col in wide.columns]
				wide['GAME_DATE'] = date

				op = LeagueDashOppPtShot(date_from_nullable=date,
					date_to_nullable=date, season=season,
					close_def_dist_range_nullable='4-6 Feet - Open',timeout=60).get_data_frames()[0]
				op = op.filter([col for col in op.columns if (re.search('_FREQUENCY$|PCT$|^G|FGM|FGA', col) == None) &
					(op[col].dtype != object)])
				op.columns = [col if re.search('FG', col) == None else 'OPEN_{}'.format(col) for col in op.columns]
				op['GAME_DATE'] = date
				df = wide.merge(op, how='left', on=['TEAM_ID', 'GAME_DATE'])
				games.append(df)

			except requests.exceptions.Timeout as e:
				logger.warning("{}: API Timeout - skipping".format(date))
			except (KeyError, ValueError) as e:
				logger.warning("{}: merge failed, missing tracking data - {}".format(date,e))
			except requests.exceptions.HTTPError as e:
				logger.warning("{}: HTTP error - {}".format(date,e))
		final = pd.concat(games) if games else pd.DataFrame()
		return final

	def get_summary(self,game_ids):
		'''Will get information for each game related to the team, pts per quarter, team advance stats, inactive players and home team
		Inputs: List of game_ids
		Output: write to sqlite table and a df
		'''

		df = pd.DataFrame()
		cols = pd.read_sql('select * from teamLog limit 1',self.conn).columns
		# Constants
		REQUESTS_PER_ITERATION = 2  # BoxScoreSummaryV2 + BoxScoreAdvancedV3
		SAFE_REQUESTS_PER_MINUTE = 550  # Conservative buffer below ~600 limit
		MIN_DELAY = 60 / (SAFE_REQUESTS_PER_MINUTE / REQUESTS_PER_ITERATION)  # ~0.22 seconds

		for ct, gameid in enumerate(tqdm(game_ids)):
			retry_count = 0
			max_retries = 3

			while retry_count < max_retries:
				try:
					# stats.nba.com summary; the live BoxScore endpoint (cdn.nba.com) is blocked by Akamai from the mini
					sm = BoxScoreSummaryV3(game_id=gameid)
					gs = sm.game_summary.get_data_frame().iloc[0]
					line = sm.line_score.get_data_frame().set_index('teamId')
					oth = sm.other_stats.get_data_frame().set_index('teamId')
					inact = sm.inactive_players.get_data_frame()
					rows = []
					for tid, oid, home in [(gs.homeTeamId, gs.awayTeamId, 1), (gs.awayTeamId, gs.homeTeamId, 0)]:
						t, o = oth.loc[tid], oth.loc[oid]
						ina = inact[inact.teamId == tid].personId.tolist()
						row = {'team_id': tid, 'game_id': gameid, 'game_date': str(gs.gameEt)[:10], 'home': home,
							'attendance': gs.attendance if home else 0,
							'win': int(line.loc[tid, 'score'] > line.loc[oid, 'score']),
							'opp_id': oid, 'inactive': ina, 'count_inactive': len(ina),
							'bench_points': t.benchPoints, 'bp_allowed': o.benchPoints,
							'points_off_turnovers': t.pointsFromTurnovers, 'to_points_allowed': o.pointsFromTurnovers,
							'points_fast_break': t.pointsFastBreak, 'fb_points_allowed': o.pointsFastBreak,
							'second_chance_points': t.pointsSecondChance, 'sc_points_allowed': o.pointsSecondChance,
							'biggest_lead': t.biggestLead, 'biggest_deficit': o.biggestLead,
							'biggest_run': t.biggestScoringRun, 'biggest_run_allowed': o.biggestScoringRun,
							'times_tied': t.timesTied}
						row.update({'q{}_pts'.format(q): line.loc[tid, 'period{}Score'.format(q)] for q in range(1, 5)})
						rows.append(row)
					bxScore = pd.DataFrame(rows)
					adv = BoxScoreAdvancedV3(gameid).get_data_frames()[1].filter(
						['gameId', 'teamId', 'assistPercentage', 'offensiveRating', 'defensiveRating', 'pace',
						 'possessions', 'offensiveReboundPercentage', 'defensiveReboundPercentage']).rename(
						columns={'gameId': 'game_id', 'teamId': 'team_id', 'assistPercentage': 'assist_percentage',
								 'offensiveRating': 'offensive_rating', 'defensiveRating': 'defensive_rating',
								 'offensiveReboundPercentage': 'off_rb_pct',
								 'defensiveReboundPercentage': 'def_rb_pct'})
					final = bxScore.merge(adv, how='left', on=['game_id', 'team_id'])
					final['season'] = self.derive_season(str(gs.gameEt)[:10])

					# for col in pd.read_sql('select * from teamLog limit 1', self.conn).columns:
					# 	if col not in final.columns:
					# 		final[col] = None

					# Success - break retry loop
					df = pd.concat([df,final])
					break

				except (KeyError, IndexError, ValueError) as e:
					logger.warning('{}: summary not available yet, skipping - {}'.format(gameid, e))
					break
				except HTTPError as e:
					if e.response.status_code == 429:  # Rate limit hit
						retry_count += 1
						wait_time = (2 ** retry_count) * 5 + random.uniform(0, 5)  # Exponential backoff
						print(f"Rate limit hit. Waiting {wait_time:.1f}s (attempt {retry_count}/{max_retries})")
						time.sleep(wait_time)
					else:
						raise

			# Consistent small delay between requests
			time.sleep(MIN_DELAY + random.uniform(0, 0.1))

			# Extra buffer every 100 requests
			if ct > 0 and ct % 100 == 0:
				time.sleep(random.uniform(2, 5))
		for col in cols:
			if col not in df.columns:
				df[col] = None
		df['inactive'] = [','.join([str(y) for y in x])  for x in df.inactive]
		return df.filter(cols)

	def get_player_info(self,pid):
		pinfo = ['PERSON_ID','DISPLAY_FIRST_LAST','HEIGHT','WEIGHT','POSITION','DRAFT_YEAR','DRAFT_NUMBER','BIRTHDATE']
		pin = CommonPlayerInfo(pid).get_data_frames()[0][pinfo]
		pin['HEIGHT'] = [int(ft)*12 + int(inch) for ft,inch in pin.HEIGHT.str.split('-')]
		pin['BIRTHDATE'] = pin.BIRTHDATE.apply(lambda x: x[:x.find('T')])
		return pin

	def clean_lgdashoppcolumns(self,df,dribble):
		df = df.filter([col for col in df.columns if (re.search('_FREQUENCY$|PCT$|^G|FGM|FGA',col)==None) &
			(df[col].dtype!=object)] )
		if dribble != False:
			df.columns = ['{}_{}'.format(col,dribble.replace(' ','_')) if col!='TEAM_ID' else col for col in df.columns] 
		return df

	def clean_shotcolumns(self,df):
		df.columns = ['{}_{}'.format(re.sub(' |-','_',a),b) if a!='' else b for a,b in df.columns]
		df = df.filter([col for col in df.columns if (re.search('ID$|^Restricted|^Mid|^In_The|^Right|^Left|^Above',col)!=None) &
			(re.search('PCT$',col)==None)])
		df.columns = ['PLAYER_ID','TEAM_ID','ra_fgm','ra_fga','paint_fgm','paint_fga','mid_fgm','mid_fga','lc_fgm',
			'lc_fga','rc_fgm','rc_fga','abv_fgm','abv_fga']
		return df

	def update_player_info(self,seasons,start_date=None):
		'''Need to run this when getting new players as well
		Inputs: list of season; start_date (YYYY-MM-DD, opening night) to also refresh rosters at season start
		Output: Update of how many rows where added
		Season start: update_player_info(['2026-27'], start_date='2026-10-20') closes last season's open roster entries
		at its final game date and opens one per rostered player for the last season in the list. Safe to re-run.
		'''
		curdb = [x[0] for x in self.conn.execute('select distinct player_id from players').fetchall()]
		final = pd.DataFrame()
		plyers = []
		sqlord = ['PERSON_ID','DISPLAY_FIRST_LAST','HEIGHT','WEIGHT','POSITION','DRAFT_YEAR','DRAFT_NUMBER','BIRTHDATE',
			'NBA All-Star', 'All-NBA1','All-NBA2','All-NBA3','All-Defensive Team1', 'All-Defensive Team2',
			'NBA Most Improved Player(null)','NBA Defensive Player of the Year','NBA Most Valuable Player',
			'NBA Finals Most Valuable Player']
		for season in seasons:
			pi = PlayerIndex(season=season).get_data_frames()[0]
			pi['PERSON_ID'] = pi.PERSON_ID.astype(str)
			roster = pi[pi.TEAM_ID != 0]
			pi = pi[~pi.PERSON_ID.isin(curdb)]
			plyers.extend(pi.PERSON_ID.values)
		plyers = list(set(plyers))
		print('Need to get {} new players'.format(len(plyers)))
		for ct,pid in enumerate(tqdm(plyers)):
			pin = self.get_player_info(pid)
			#award = self.get_awards(pid)
			#ply = pin.merge(award,how='left',on='PERSON_ID')
			final = pd.concat([final,pin])

			time.sleep(np.random.choice(range(2,5)))
			if ct % 50==0 and ct != 0:
				time.sleep(300)
			try:
				if ct % 25 ==0 and ct != 0:
					final.to_pickle('data/pickle/awards.pkl')
			except:
				print('couldnt find file')
		for col in sqlord:
			if col not in final.columns:
				final[col] = None
		self.insert_data(final.filter(sqlord),'players')
		if start_date is not None:
			end = self.conn.execute('select max(game_date) from teamLog where game_date < ?', (start_date,)).fetchone()[0]
			new = [(str(t), seasons[-1], p, start_date) for t, p in roster[['TEAM_ID','PERSON_ID']].values]
			with self.conn:
				closed = self.conn.execute('update rosters set endDate = ? where endDate is null and seasonYear != ?', (end, seasons[-1])).rowcount
				added = self.conn.executemany('insert or ignore into rosters (teamId, seasonYear, playerId, startDate, endDate) values (?, ?, ?, ?, NULL)', new).rowcount
			print('Rosters: closed {} entries at {}, opened {} for {}'.format(closed, end, added, seasons[-1]))
		return final

	def get_first_buckets(self,game_dates):
		'''
		Goes through the play-by-play data and grabs the first basket by the home and away team and puts down the first team and game bucket
		Input: list of game dates - can be the min/max if doing more than two
		Output: dataframe
		'''
		l = []
		print('getting first buckets : at {}'.format(time.strftime('%H:%M')))
		games = self.get_games(min(game_dates),max(game_dates))
		if len(game_dates)>3:
			gameids = games[games.GAME_DATE.isin(game_dates)].GAME_ID.unique()
		else:
			gameids = games.GAME_ID.unique() 
		for ct,gameid in enumerate(tqdm(gameids)):
			df = PlayByPlayV3(gameid).get_data_frames()[0]
			try:
				aind = df[(df.actionType == 'Made Shot') & (df.location == 'v')].personId.values[0]
				aev = df[(df.actionType == 'Made Shot') & (df.personId == aind)].actionNumber.min()
				hind = df[(df.actionType == 'Made Shot') & (df.location == 'h')].personId.values[0]
				hev = df[(df.actionType == 'Made Shot') & (df.personId == hind)].actionNumber.min()
				gd = {'gameid':gameid,'homePlayer':hind,
					'awayPlayer':aind,
					'firstPlayer':aind if aev < hev else hind}
				bskts = set([(gd['gameid'],v,1,1)  if list(gd.values()).count(v) ==2 else (gd['gameid'],v,1,0) for k,v in gd.items() if k!='gameid'])
			except IndexError:
				gd = {'gameid':gameid,'homePlayer':'999',
					'awayPlayer':'999',
					'firstPlayer':'999'}
				bskts = set([(gd['gameid'],v,1,1)  if list(gd.values()).count(v) ==2 else (gd['gameid'],v,1,0) for k,v in gd.items() if k!='gameid'])
			#bdf = pd.DataFrame(bskts,columns = ['GAME_ID','PLAYER_ID','teamFirst','gameFirst'])
			l.append(bskts)
			time.sleep(np.random.choice(range(1,5)))

		df = pd.DataFrame([x for y in l for x in y],columns = ['GAME_ID','PLAYER_ID','team_first','game_first'])
		print('\tcompleted at {}'.format(time.strftime('%H:%M')))
		return df

	def get_tracking_data(self,game_dates):
		try:
			dCols = ['PLAYER_ID', 'GAME_DATE','DRIVE_FGM', 'DRIVE_FGA', 'DRIVE_PASSES', 'DRIVE_AST', 'DRIVE_TOV', 'DRIVE_PF']
			puCols = ['PLAYER_ID',  'PULL_UP_FGM', 'PULL_UP_FGA', 'PULL_UP_FG3M', 'PULL_UP_FG3A', ]
			csCols = ['PLAYER_ID', 'CATCH_SHOOT_FGM', 'CATCH_SHOOT_FGA', 'CATCH_SHOOT_FG3M', 'CATCH_SHOOT_FG3A']
			passCols = ['PLAYER_ID',   'PASSES_MADE', 'PASSES_RECEIVED', 'FT_AST', 'SECONDARY_AST', 'POTENTIAL_AST', 'AST_PTS_CREATED',
						'AST_ADJ']
			touchCols = ['PLAYER_ID', 'TOUCHES', 'FRONT_CT_TOUCHES', 'TIME_OF_POSS', 'AVG_SEC_PER_TOUCH', 'AVG_DRIB_PER_TOUCH',
						'ELBOW_TOUCHES', 'POST_TOUCHES', 'PAINT_TOUCHES']
			ord =['PLAYER_ID',  'GAME_DATE', 'DRIVE_FGM',
		   'DRIVE_FGA', 'DRIVE_PASSES', 'DRIVE_AST', 'DRIVE_TOV', 'DRIVE_PF',
		   'PULL_UP_FG2M', 'PULL_UP_FG2A',
		   'PULL_UP_FG3M', 'PULL_UP_FG3A', 'CATCH_SHOOT_FG2M', 'CATCH_SHOOT_FG2A',
		   'CATCH_SHOOT_FG3M', 'CATCH_SHOOT_FG3A', 'PASSES_MADE',
		   'PASSES_RECEIVED', 'FT_AST', 'SECONDARY_AST', 'POTENTIAL_AST',
		   'AST_PTS_CREATED', 'AST_ADJ'] + ['{}_{}'.format(o, s) for o in ['Wide_Open', 'Open', 'Tight', 'Very_Tight']
		                                   for s in ['FG2M', 'FG2A', 'FG3M', 'FG3A']] + touchCols[1:]
			mergeCols = ['PLAYER_ID']
			final = pd.DataFrame(columns=ord)
			l = []
			for date in tqdm(game_dates):

				season = self.derive_season(date)
				drives = LeagueDashPtStats(date_from_nullable = date,date_to_nullable = date,season=season,
						pt_measure_type = 'Drives', player_or_team = 'Player',timeout=60).get_data_frames()[0]
				drives['GAME_DATE'] = date
				drives = drives.filter(dCols)
				time.sleep(.8)
				pullups = LeagueDashPtStats(date_from_nullable=date, date_to_nullable=date,season=season,
										   pt_measure_type='PullUpShot', player_or_team='Player'
											,timeout=60).get_data_frames()[0]
				pullups = pullups.filter(puCols)
				pullups['PULL_UP_FG2M'] = pullups['PULL_UP_FGM'] - pullups['PULL_UP_FG3M']
				pullups['PULL_UP_FG2A'] = pullups['PULL_UP_FGA'] - pullups['PULL_UP_FG3A']
				time.sleep(.8)
				catchSht = LeagueDashPtStats(date_from_nullable=date, date_to_nullable=date,season=season,
										   pt_measure_type='CatchShoot', player_or_team='Player',
											 timeout=60).get_data_frames()[0]
				catchSht = catchSht.filter(csCols)
				catchSht['CATCH_SHOOT_FG2M'] =  catchSht['CATCH_SHOOT_FGM'] - catchSht['CATCH_SHOOT_FG3M']
				catchSht['CATCH_SHOOT_FG2A'] = catchSht['CATCH_SHOOT_FGA'] - catchSht['CATCH_SHOOT_FG3A']
				time.sleep(.8)
				passes = LeagueDashPtStats(date_from_nullable=date, date_to_nullable=date,season=season,
										   pt_measure_type='Passing', player_or_team='Player'
										   ,timeout=60).get_data_frames()[0]
				passes = passes.filter(passCols)
				time.sleep(.8)
				touches = LeagueDashPtStats(date_from_nullable=date, date_to_nullable=date,season=season,
										   pt_measure_type='Possessions', player_or_team='Player'
										   ,timeout=60).get_data_frames()[0]
				touches = touches.filter(touchCols)

				pop = self.get_open_player_shots([date]).drop(columns='GAME_DATE')  # drives already has GAME_DATE
				games = drives.merge(pullups,how='left',on=mergeCols)
				games = games.merge(catchSht,how='left',on=mergeCols)
				games = games.merge(passes,how='left',on=mergeCols)
				games = games.merge(pop,how='left',on=mergeCols)
				games = games.merge(touches,how='left',on=mergeCols)
				l.append(games)
			final = pd.concat(l).reindex(columns=ord)
			final['PLAYER_ID'] = final.PLAYER_ID.astype(int).astype(str)  # stored as text, like the other tables
			self.insert_data(final,'playerTracking')
			logger.info("{}: loaded {} player tracking rows".format(', '.join(game_dates), len(final)))

		except (KeyError, ValueError) as e:
			logger.warning("{}: tracking data unavailable - {}".format(date, e))
		return final.reindex(columns=ord)


