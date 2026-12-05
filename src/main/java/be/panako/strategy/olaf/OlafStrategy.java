/***************************************************************************
*                                                                          *
* Panako - acoustic fingerprinting                                         *
* Copyright (C) 2014 - 2022 - Joren Six / IPEM                             *
*                                                                          *
* This program is free software: you can redistribute it and/or modify     *
* it under the terms of the GNU Affero General Public License as           *
* published by the Free Software Foundation, either version 3 of the       *
* License, or (at your option) any later version.                          *
*                                                                          *
* This program is distributed in the hope that it will be useful,          *
* but WITHOUT ANY WARRANTY; without even the implied warranty of           *
* MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the            *
* GNU Affero General Public License for more details.                      *
*                                                                          *
* You should have received a copy of the GNU Affero General Public License *
* along with this program.  If not, see <http://www.gnu.org/licenses/>     *
*                                                                          *
****************************************************************************
*    ______   ________   ___   __    ________   ___   ___   ______         *
*   /_____/\ /_______/\ /__/\ /__/\ /_______/\ /___/\/__/\ /_____/\        *
*   \:::_ \ \\::: _  \ \\::\_\\  \ \\::: _  \ \\::.\ \\ \ \\:::_ \ \       *
*    \:(_) \ \\::(_)  \ \\:. `-\  \ \\::(_)  \ \\:: \/_) \ \\:\ \ \ \      *
*     \: ___\/ \:: __  \ \\:. _    \ \\:: __  \ \\:. __  ( ( \:\ \ \ \     *
*      \ \ \    \:.\ \  \ \\. \`-\  \ \\:.\ \  \ \\: \ )  \ \ \:\_\ \ \    *
*       \_\/     \__\/\__\/ \__\/ \__\/ \__\/\__\/ \__\/\__\/  \_____\/    *
*                                                                          *
****************************************************************************
*                                                                          *
*                              Panako                                      *
*                       Acoustic Fingerprinting                            *
*                                                                          *
****************************************************************************/

package be.panako.strategy.olaf;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.util.*;
import java.util.logging.Logger;

import be.panako.strategy.QueryResult;
import be.panako.strategy.QueryResultHandler;
import be.panako.strategy.Strategy;
import be.panako.strategy.olaf.storage.*;
import be.panako.util.*;
import be.tarsos.dsp.AudioDispatcher;
import be.tarsos.dsp.io.jvm.AudioDispatcherFactory;
import be.tarsos.dsp.util.PitchConverter;

/**
 * The algorithm implemented here is inspired by the 'shazam' algorithm but does differ in a few crucial elements.
 *
 * A fingerprint consists of three spectral peaks
 * The matching step allows for moderate time stretching amounts
 *
 *
 */
public class OlafStrategy extends Strategy {
	private static final int MAX_TIME = 5_000_000;
	private static final int STORE_CHUNK_SECONDS = 300;
	private static final int STORE_OVERLAP_SECONDS = 2;
	
	private final static Logger LOG = Logger.getLogger(OlafStrategy.class.getName());

	private OlafStorage db;

	/**
	 * Create an instance
	 */
	public OlafStrategy(){

	}

	private OlafStorage getStorage(){
		if (db ==null){
			OlafStorage db;
			if (Config.get(Key.OLAF_STORAGE).equalsIgnoreCase("LMDB")) {
				db = OlafStorageKV.getInstance();
			}else if (Config.get(Key.OLAF_STORAGE).equalsIgnoreCase("CLICKHOUSE")) {
				db = OlafStorageClickHouse.getInstance();
			}else if (Config.get(Key.OLAF_STORAGE).equalsIgnoreCase("FILE")) {
				db = OlafStorageFile.getInstance();
			}else {
				db = OlafStorageMemory.getInstance();
			}

			if(Config.getBoolean(Key.OLAF_CACHE_TO_FILE) && db != OlafStorageFile.getInstance()) {
				LOG.info("Using "+ db.getClass().getSimpleName() + " storage with caching front.");
				db = new OlafCachingStorage(OlafStorageFile.getInstance(),db);
			}else {
				LOG.info("Using " + db.getClass().getSimpleName() + " as storage.");
			}
			this.db = db;
		}
		return db;
	}
	
	@Override
	public double store(String resource, String description) {

		OlafStorage db = getStorage();
		int resourceID = FileUtils.getIdentifier(resource);
		float expectedDuration = AudioFileUtils.audioFileDurationInSeconds(new File(resource));
		if (expectedDuration > STORE_CHUNK_SECONDS) {
			return storeInChunks(resource, db, resourceID, expectedDuration);
		}
		List<OlafFingerprint> prints = toFingerprints(resource);
		for (OlafFingerprint print : prints) {
			db.addToStoreQueue(print.hash(), resourceID, print.t1);
		}
		db.processStoreQueue();
		float duration = prints.isEmpty() ? 0 : blocksToSeconds(prints.get(prints.size() - 1).t3);
		db.storeMetadata(resourceID, resource, duration, prints.size());
		return duration;
	}

	private double storeInChunks(String resource, OlafStorage storage, int resourceID, float expectedDuration) {
		OlafStorageClickHouse clickHouse = Config.get(Key.OLAF_STORAGE).equalsIgnoreCase("CLICKHOUSE")
				? OlafStorageClickHouse.getInstance() : null;
		int sampleRate = Config.getInt(Key.OLAF_SAMPLE_RATE);
		int stepSize = Config.getInt(Key.OLAF_STEP_SIZE);
		int fftSize = Config.getInt(Key.OLAF_SIZE);
		int count = 0;
		float decodedEnd = 0;
		try {
			// A retry can recognize an interrupted store without scanning the fingerprint table.
			storage.storeMetadata(resourceID, resource, 0, 0);
			for (int coreStart = 0; coreStart < expectedDuration; coreStart += STORE_CHUNK_SECONDS) {
				int offsetFrames = (int) Math.floor(Math.max(0, coreStart - STORE_OVERLAP_SECONDS) * sampleRate / stepSize);
				double start = offsetFrames * (double) stepSize / sampleRate;
				double stop = Math.min(expectedDuration, coreStart + STORE_CHUNK_SECONDS + STORE_OVERLAP_SECONDS);
				AudioDispatcher dispatcher = AudioDispatcherFactory.fromPipe(resource, sampleRate, fftSize,
						fftSize - stepSize, start, stop - start);
				OlafEventPointProcessor processor = new OlafEventPointProcessor(fftSize);
				dispatcher.addAudioProcessor(processor);
				dispatcher.run();
				float processed = dispatcher.secondsProcessed();
				if (processed <= 0 || (processed + 1 < stop - start && stop < expectedDuration - 1)) {
					throw new IllegalStateException("Audio decode ended before chunk " + coreStart + "s");
				}
				int coreStartFrames = (int) Math.round(coreStart * sampleRate / stepSize);
				int coreEndFrames = (int) Math.round(Math.min(expectedDuration,
						coreStart + STORE_CHUNK_SECONDS) * sampleRate / stepSize);
				for (OlafFingerprint print : processor.getFingerprints()) {
					int absoluteT1 = offsetFrames + print.t1;
					if (absoluteT1 >= coreStartFrames && absoluteT1 < coreEndFrames) {
						storage.addToStoreQueue(print.hash(), resourceID, absoluteT1);
						count++;
					}
				}
				storage.processStoreQueue();
				decodedEnd = (float) Math.max(decodedEnd, start + processed);
				LOG.info("Stored chunk " + coreStart + "s for '" + resource + "'");
			}
			if (count == 0 || decodedEnd + 1 < expectedDuration) {
				throw new IllegalStateException("Audio decode incomplete for " + resource);
			}
			storage.storeMetadata(resourceID, resource, expectedDuration, count);
			LOG.info("Stored " + count + " fingerprints for '" + resource + "', id: " + resourceID);
			return expectedDuration;
		} catch (RuntimeException e) {
			storage.clearStoreQueue();
			if (clickHouse != null && clickHouse.deleteByResourceId(resourceID) < 0) {
				LOG.warning("Could not clear partial fingerprints for " + resource);
			}
			throw e;
		}
	}

	@Override
	public double delete(String resource) {
		OlafStorage db = getStorage();

		List<OlafFingerprint> prints = toFingerprints(resource);

		int resourceID = FileUtils.getIdentifier(resource);
		//delete
		for(OlafFingerprint print : prints) {
			long hash = print.hash();
			int printT1 = print.t1;
			db.addToDeleteQueue(hash, resourceID, printT1);
		}
		db.processDeleteQueue();

		//delete meta-data as well
		float duration = 0;
		if(prints.size() != 0) {
			duration = blocksToSeconds(prints.get(prints.size()-1).t3);
		}else {
			LOG.warning("Warning: no prints extracted for " + resource);
		}

		db.deleteMetadata((long) resourceID);

		//storage is done:
		//try to clear memory
		System.gc();

		return duration;
	}

	/**
	 * For the resource with a certain path, either use a cached file with fingerprints or
	 * extract fingerprints.
	 * @param resource The path to the audio resource
	 * @return A list of fingerprints
	 */
	public List<OlafFingerprint> toFingerprints(String resource){
		return toFingerprints(resource,0,MAX_TIME);
	}

	/**
	 * Extracts fingerprints for part of a resource.
	 * @param resource The path to the audio resource
	 * @param startTimeOffset Start of the part, in seconds
	 * @param numberOfSeconds Length of the part, in seconds
	 * @return Fingerprints. When decoded from audio, {@code t1} counts blocks from
	 *         {@code startTimeOffset}; prints read from the cache keep their absolute {@code t1}.
	 */
	public List<OlafFingerprint> toFingerprints(String resource,double startTimeOffset,double numberOfSeconds){
		if(Config.getBoolean(Key.OLAF_USE_CACHED_PRINTS)) {
			String folder = Config.get(Key.OLAF_CACHE_FOLDER);
			folder = FileUtils.expandHomeDir(folder);
			String tdbPath =  FileUtils.combine(folder,resolve(resource) + ".tdb");

			if(FileUtils.exists(tdbPath)) {
				List<OlafFingerprint> prints = new ArrayList<>();
				List<long[]> printData = readFingerprintFile(tdbPath);
				for(long[] data : printData) {
					long fingerprintHash = data[0];
					int t1 = (int) data[2];
					float t1InSeconds = blocksToSeconds(t1);

					//skip all fingerprints after stop time
					if(t1InSeconds > startTimeOffset + numberOfSeconds)
						break;
					//only add prints if they are after the start time offset
					if(t1InSeconds >= startTimeOffset)
						prints.add(new OlafFingerprint(fingerprintHash,t1));
				}
				LOG.info(String.format("Read %d cached fingerprints from file '%s' (start: %.3f sec, stop: %.3f sec) for '%s'", prints.size(),tdbPath,startTimeOffset,startTimeOffset+numberOfSeconds,resource));
				return prints;
			}else{
				LOG.info(String.format("Could not read cached fingerprints from file '%s' for '%s'",tdbPath,resource));
			}
		} //else no cached prints are found

		int samplerate, size, overlap;
		samplerate = Config.getInt(Key.OLAF_SAMPLE_RATE);
		size = Config.getInt(Key.OLAF_SIZE);
		overlap = size - Config.getInt(Key.OLAF_STEP_SIZE);
		
		AudioDispatcher d;
		
		if(numberOfSeconds==MAX_TIME)
			d = AudioDispatcherFactory.fromPipe(resource, samplerate, size, overlap,startTimeOffset);
		else
			d = AudioDispatcherFactory.fromPipe(resource, samplerate, size, overlap,startTimeOffset,numberOfSeconds);
		
		OlafEventPointProcessor eventPointProcessor = new OlafEventPointProcessor(size);
		d.addAudioProcessor(eventPointProcessor);
		d.run();
		
		return eventPointProcessor.getFingerprints();
	}

	private List<OlafEventPoint> toEventpoints(String resource){
		int samplerate, size, overlap;
		samplerate = Config.getInt(Key.OLAF_SAMPLE_RATE);
		size = Config.getInt(Key.OLAF_SIZE);
		overlap = size - Config.getInt(Key.OLAF_STEP_SIZE);

		AudioDispatcher d;
		d = AudioDispatcherFactory.fromPipe(resource, samplerate, size, overlap,0);
		OlafEventPointProcessor eventPointProcessor = new OlafEventPointProcessor(size);
		d.addAudioProcessor(eventPointProcessor);
		d.run();

		return eventPointProcessor.getEventPoints();
	}
	
	private float blocksToSeconds(int t) {		
		return t * (Config.getInt(Key.OLAF_STEP_SIZE)/(float) Config.getInt(Key.OLAF_SAMPLE_RATE));
	}

	private float binToHz(int f) {
		double sampleRate = Config.getFloat(Key.OLAF_SAMPLE_RATE);
		double fftSize = Config.getFloat(Key.OLAF_SIZE);
		double binSizeInHz = sampleRate / fftSize;
		double centerBinFrequencyInHz = f * binSizeInHz + binSizeInHz /2.0;
		return (float) centerBinFrequencyInHz;
	}

	/** Hits of one candidate that line up in time, and the time factor they imply. */
	public static final class FilteredHits {
		/** Aligned hits, ordered by query time. */
		public final List<OlafMatch> hits;
		/** Playback speed of the query relative to the reference (1 = same speed). */
		public final float timeFactor;

		FilteredHits(List<OlafMatch> hits, float timeFactor) {
			this.hits = hits;
			this.timeFactor = timeFactor;
		}
	}

	/**
	 * Fits a line through the most common time offsets of the first and last hits of
	 * one candidate and keeps the hits within {@code OLAF_QUERY_RANGE} of that line.
	 * Sorts {@code hitlist} by query time.
	 *
	 * @param hitlist All hits of one candidate; must not be empty
	 * @param minimumUnfilteredHits Lower bound for the size of the first/last hit samples
	 * @return The aligned hits, or {@code null} when the time factor is outside
	 *         {@code OLAF_MIN_TIME_FACTOR}..{@code OLAF_MAX_TIME_FACTOR}
	 */
	public static FilteredHits filterHits(List<OlafMatch> hitlist, int minimumUnfilteredHits) {
		//sort by query time
		Collections.sort(hitlist, (Comparator<? super OlafMatch>) (OlafMatch a, OlafMatch b) -> Integer.valueOf(a.queryTime).compareTo(Integer.valueOf(b.queryTime)));

		//view the first and last hits (max 250)
		int maxPartListSize = Config.getInt(Key.OLAF_HIT_PART_MAX_SIZE);
		int partDivider = Config.getInt(Key.OLAF_HIT_PART_DIVIDER);
		int partListLength = Math.min(maxPartListSize,Math.max(minimumUnfilteredHits,hitlist.size()/partDivider));
		partListLength = Math.min(partListLength, hitlist.size());

		List<OlafMatch> firstHits = hitlist.subList(0, partListLength);
		List<OlafMatch> lastHits  = hitlist.subList(hitlist.size()-partListLength, hitlist.size());

		//find the first x1 where delta t is equals to the median delta t
		float y1 = mostCommonDeltaTforHitList(firstHits);
		float x1 = 0;
		for(int i = 0 ; i < firstHits.size() ; i++) {
			OlafMatch hit = firstHits.get(i);
			int diff = hit.deltaT();
			if(diff == y1) {
				x1 = hit.queryTime;
				break;
			}
		}

		//find the first x2 where delta t is equals to the median delta t
		float y2 = mostCommonDeltaTforHitList(lastHits);
		float x2 = 0;
		for(int i = lastHits.size() - 1 ; i >= 0 ; i--) {
			OlafMatch hit = lastHits.get(i);
			int diff = hit.deltaT();
			if(diff == y2) {
				x2 = hit.queryTime;
				break;
			}
		}

		float slope = (y2-y1)/(x2-x1);
		float offset = -x1 * slope + y1;
		float timeFactor = 1-slope;

		//only continue processing when time factor is reasonable
		if(!(timeFactor > Config.getFloat(Key.OLAF_MIN_TIME_FACTOR) && timeFactor < Config.getFloat(Key.OLAF_MAX_TIME_FACTOR))) {
			return null;
		}

		//threshold in time bins
		double threshold = Config.getFloat(Key.OLAF_QUERY_RANGE);
		List<OlafMatch> filteredHits = new ArrayList<>();
		for (OlafMatch hit : hitlist) {
			float yActual = hit.deltaT();
			float x = hit.queryTime;
			float yPredicted = slope * x + offset;
			//should be within an expected range
			if(Math.abs(yActual-yPredicted) <= threshold) {
				filteredHits.add(hit);
			}
		}
		return new FilteredHits(filteredHits, timeFactor);
	}

	private static int mostCommonDeltaTforHitList(List<OlafMatch> hitList) {
		Map<Integer,Integer> countPerDiff = new HashMap<>();
		hitList.forEach(hit -> {
			// Reuse the boxed key for lookup and update. Keep HashMap insertion
			// order and the strict maximum comparison below: ties affect matching.
			Integer deltaT = hit.deltaT();
			Integer count = countPerDiff.get(deltaT);
			countPerDiff.put(deltaT, count == null ? 1 : count + 1);
		});
		
		int maxCount = 0;
		int mostCommonDeltaT = 0;
		for(Map.Entry<Integer,Integer> entry : countPerDiff.entrySet()) {
			int count = entry.getValue();
			if(count > maxCount) {
				maxCount = count;
				mostCommonDeltaT = entry.getKey();
			}
		}
		return mostCommonDeltaT;
	}

	@Override
	public void query(String query, int maxNumberOfResults, Set<Integer> avoid, QueryResultHandler handler) {
		query(query,maxNumberOfResults,avoid,handler,0,MAX_TIME);
	}


	private void query(String query, int maxNumberOfResults, Set<Integer> avoid, QueryResultHandler handler, double startTimeOffset,double numberOfSeconds ) {
		
		final String queryPath ;
		List<OlafFingerprint> prints;
		if(numberOfSeconds != MAX_TIME) {
			queryPath = query + "-" + startTimeOffset + "_" + (startTimeOffset+numberOfSeconds);
			prints = toFingerprints(query,startTimeOffset,numberOfSeconds);
		}else {
			queryPath = query;
			prints = toFingerprints(query);
		}
		queryPrints(queryPath, prints, maxNumberOfResults, avoid, handler);
	}

	/**
	 * Matches fingerprints that were already extracted, without reading audio.
	 * Query times in the results come from {@code t1} of the prints, so callers
	 * that pass a time slice should rebase {@code t1} to the start of that slice.
	 *
	 * @param queryPath Label reported as {@link QueryResult#queryPath}
	 * @param prints Fingerprints to match; only {@code hash()} and {@code t1} are used
	 * @param maxNumberOfResults Maximum number of results passed to the handler
	 * @param avoid Resource identifiers to skip
	 * @param handler Receives the results, best score first
	 */
	public void queryPrints(String queryPath, List<OlafFingerprint> prints, int maxNumberOfResults,
			Set<Integer> avoid, QueryResultHandler handler) {
		final OlafStorage db = getStorage();
		
		Map<Long,OlafFingerprint> printMap = new HashMap<>();
		
		//query
		for(OlafFingerprint print : prints) {
			long hash = print.hash();
			db.addToQueryQueue(hash);
			printMap.put(hash, print);
		}
		
		//fingerprint hash to info
		Map<Long,List<OlafHit>> matchAccumulator = new HashMap<>();
		
		StopWatch w = new StopWatch();
		int queryRange = Config.getInt(Key.OLAF_QUERY_RANGE); 
		db.processQueryQueue(matchAccumulator,queryRange , avoid);
		
		LOG.info(String.format("Query for %d prints, %d matches in %s \n", printMap.size(),matchAccumulator.size(), w.formattedToString()));
		
		 HashMap<Integer,List<OlafMatch>> hitsPerIdentifer = new HashMap<>();
		 
		 final List<QueryResult> queryResults = new ArrayList<>();
		 
		 drainHits(matchAccumulator, printMap, hitsPerIdentifer);
		 printMap.clear();

		 int minimumUnfilteredHits = Config.getInt(Key.OLAF_MIN_HITS_UNFILTERED);
		 int minimumFilteredHits = Config.getInt(Key.OLAF_MIN_HITS_FILTERED);
		 
		 List<Integer> matchesToDelete = new ArrayList<>();
		 hitsPerIdentifer.forEach((identifier, hitlist) -> {
			 if(hitlist.size() < minimumUnfilteredHits) {
				 matchesToDelete.add(identifier);
			 }
		 });
		 
		 matchesToDelete.forEach( identifier ->{
			 hitsPerIdentifer.remove(identifier);
			 //System.out.println("Removed " + identifier);
		 });
		 
		 hitsPerIdentifer.forEach((identifier, hitlist) -> {
			 //System.out.println("Matches " + identifier + " matches " + hitlist.size());
			 
			 FilteredHits aligned = filterHits(hitlist, minimumUnfilteredHits);
			 //ignore resources with a bad time factor or too few filtered hits remaining
			 if(aligned == null || aligned.hits.size() <= minimumFilteredHits) return;
			 final List<OlafMatch> filteredHits = aligned.hits;
			 final float timeFactor = aligned.timeFactor;
			 {
					 float minDuration = Config.getFloat(Key.OLAF_MIN_MATCH_DURATION);
					 float queryStart = blocksToSeconds(filteredHits.get(0).queryTime);
					 float queryStop = blocksToSeconds(filteredHits.get(filteredHits.size()-1).queryTime);
					 float duration = queryStop - queryStart;
					 System.out.printf("Matches %d (id) Filtered hits: %d (#) query start %.2f (s) , query stop %.2f (s) \n",identifier, filteredHits.size(),queryStart,queryStop);

					 if(duration >= minDuration) {
						 int score = filteredHits.size();
						 float frequencyFactor = 1.0f;
						 
						 float refStart = blocksToSeconds(filteredHits.get(0).matchTime);
						 float refStop =  blocksToSeconds(filteredHits.get(filteredHits.size()-1).matchTime);
						 
						 //retrieve meta-data
						 OlafResourceMetadata metadata = db.getMetadata((long) identifier);
						 if (metadata == null || metadata.duration <= 0 || metadata.numFingerprints <= 0) return;
						 String refPath = metadata.path;
						 
						 //Construct a histogram with the number of matches for each second
						 //Ideally there is a more or less equal number of matches each second
						 // note that the last second might not be a full second
						 TreeMap<Integer,Integer> matchesPerSecondHistogram = new TreeMap<>();
						 for(OlafMatch hit : filteredHits) {
							 //if(hit.identifier!= FileUtils.getIdentifier(queryPath))
								 //System.out.printf("%d %d %d %d %d\n", hit.identifier, hit.matchTime, hit.queryTime, hit.originalHash, hit.matchedNearHash);
							 float offsetInSec = blocksToSeconds(hit.matchTime) - refStart;
							 int secondBin = (int) offsetInSec;
							 if(!matchesPerSecondHistogram.containsKey(secondBin))
								 matchesPerSecondHistogram.put(secondBin, 0);
							 matchesPerSecondHistogram.put(secondBin, matchesPerSecondHistogram.get(secondBin)+1);
						 }
						
						 //number of seconds bins
						 float numberOfMatchingSeconds = (float) Math.ceil(refStop - refStart);
						 float emptySeconds = numberOfMatchingSeconds - matchesPerSecondHistogram.size();
						 float percentOfSecondsWithMatches = 1 - (emptySeconds / numberOfMatchingSeconds);
						 
						 if(percentOfSecondsWithMatches >= Config.getFloat(Key.OLAF_MIN_SEC_WITH_MATCH)){
						 	QueryResult r = new QueryResult(queryPath,queryStart, queryStop, refPath, "" + identifier, refStart, refStop,  score, timeFactor, frequencyFactor,percentOfSecondsWithMatches);
						 	queryResults.add(r);
						 }
					 }
				 }
		 });

		 //fallback to simple histogram method
		if (queryResults.isEmpty() && Config.getBoolean(Key.OLAF_MATCH_FALLBACK_TO_HIST)) {
			int histogramBinSize = 5;
			hitsPerIdentifer.forEach((identifier, hitlist) -> {
				Map<Integer,Integer> countPerDiff = new HashMap<>();
				hitlist.forEach((hit)->{
					//Histogram per 5 time bins to allow some variation in tdiff
					int deltaT = hit.deltaT() / histogramBinSize;
					if(!countPerDiff.containsKey(deltaT)) countPerDiff.put(deltaT, 0);
					countPerDiff.put(deltaT, countPerDiff.get(deltaT)+1);
				});

				int maxCount = 0;
				int mostCommonDeltaT = 0;
				for(Map.Entry<Integer,Integer> entry : countPerDiff.entrySet()) {
					int count = entry.getValue();
					if(count > maxCount) {
						maxCount = count;
						mostCommonDeltaT = entry.getKey();
					}
				}

				final int mostDeltaT = mostCommonDeltaT * histogramBinSize;
				List<OlafMatch> filteredHits = new ArrayList<>();
				if(maxCount > minimumUnfilteredHits){
					hitlist.forEach( hit ->{
						if( Math.abs(mostDeltaT - hit.deltaT() ) <= histogramBinSize)
							filteredHits.add(hit);
					});
				}



				if(filteredHits.size() > minimumFilteredHits) {
					float minDuration = Config.getFloat(Key.OLAF_MIN_MATCH_DURATION);
					float queryStart = blocksToSeconds(filteredHits.get(0).queryTime);
					float queryStop = blocksToSeconds(filteredHits.get(filteredHits.size() - 1).queryTime);
					float duration = queryStop - queryStart;
					System.out.printf("Matches %d (id) Filtered hits: %d (#) query start %.2f (s) , query stop %.2f (s) \n", identifier, filteredHits.size(), queryStart, queryStop);

					if (duration >= minDuration) {
						int score = filteredHits.size();
						float frequencyFactor = 1.0f;

						float refStart = blocksToSeconds(filteredHits.get(0).matchTime);
						float refStop = blocksToSeconds(filteredHits.get(filteredHits.size() - 1).matchTime);

						//retrieve meta-data
						OlafResourceMetadata metadata = db.getMetadata((long) identifier);
						if (metadata == null || metadata.duration <= 0 || metadata.numFingerprints <= 0) return;
						String refPath = metadata.path;

						//Construct a histogram with the number of matches for each second
						//Ideally there is a more or less equal number of matches each second
						// note that the last second might not be a full second
						TreeMap<Integer, Integer> matchesPerSecondHistogram = new TreeMap<>();
						for (OlafMatch hit : filteredHits) {
							//if(hit.identifier!= FileUtils.getIdentifier(queryPath))
							//System.out.printf("%d %d %d %d %d\n", hit.identifier, hit.matchTime, hit.queryTime, hit.originalHash, hit.matchedNearHash);
							float offsetInSec = blocksToSeconds(hit.matchTime) - refStart;
							int secondBin = (int) offsetInSec;
							if (!matchesPerSecondHistogram.containsKey(secondBin))
								matchesPerSecondHistogram.put(secondBin, 0);
							matchesPerSecondHistogram.put(secondBin, matchesPerSecondHistogram.get(secondBin) + 1);
						}

						//number of seconds bins
						float numberOfMatchingSeconds = (float) Math.ceil(refStop - refStart);
						float emptySeconds = numberOfMatchingSeconds - matchesPerSecondHistogram.size();
						float percentOfSecondsWithMatches = 1 - (emptySeconds / numberOfMatchingSeconds);

						if (percentOfSecondsWithMatches >= Config.getFloat(Key.OLAF_MIN_SEC_WITH_MATCH) ) {
							QueryResult r = new QueryResult(queryPath, queryStart, queryStop, refPath, "" + identifier, refStart, refStop, score, 1.0f, frequencyFactor, percentOfSecondsWithMatches);
							queryResults.add(r);
						}
					}
				}
			});
		}
		 
		 if (queryResults.isEmpty()) {
			 handler.handleEmptyResult(QueryResult.emptyQueryResult(queryPath,0,0));
		 }else {
			 //sort results by score desc
			 queryResults.sort((Comparator<? super QueryResult>) (QueryResult a, QueryResult b) -> Integer.valueOf((int) b.score).compareTo(Integer.valueOf((int) a.score)));
			 //limit results to max number of results, if needed
			 List<QueryResult> finalResults = queryResults;
			 if(queryResults.size()>maxNumberOfResults) {
				 finalResults = queryResults.subList(0, maxNumberOfResults);
			 }
			 //handle the results in order (best score first)
			 for(QueryResult r : finalResults) {
				 handler.handleQueryResult(r);
			 }
		 }
	}

	/** Consume database hits as matches are created, avoiding two full live copies. */
	static void drainHits(Map<Long, List<OlafHit>> accumulator,
			Map<Long, OlafFingerprint> prints, Map<Integer, List<OlafMatch>> matches) {
		OlafMatchBuckets buckets = new OlafMatchBuckets(matches);
		var entries = accumulator.entrySet().iterator();
		while (entries.hasNext()) {
			var entry = entries.next();
			int queryTime = prints.get(entry.getKey()).t1;
			var hits = entry.getValue().listIterator();
			while (hits.hasNext()) {
				OlafHit dbHit = hits.next();
				OlafMatch hit = new OlafMatch();
				hit.identifier = dbHit.resourceID;
				hit.matchTime = dbHit.t;
				hit.originalHash = dbHit.originalHash;
				hit.matchedNearHash = dbHit.matchedNearHash;
				hit.queryTime = queryTime;
				buckets.get(hit.identifier).add(hit);
				// Release even a very large bucket incrementally, without shifting its array.
				hits.set(null);
			}
			entries.remove();
		}
	}

	@Override
	public void monitor(String query, int maxNumberOfResults, Set<Integer> avoid, QueryResultHandler handler) {
		int overlapInSeconds = Config.getInt(Key.MONITOR_OVERLAP); // 5
		int stepSizeInSeconds = Config.getInt(Key.MONITOR_STEP_SIZE); //25

		// Get the total duration efficiently
		double totalDuration = AudioFileUtils.audioFileDurationInSeconds(new File(query));
		
		//Steps: 0-25s ; 20-45s ; 40-65s ...
		int actualStep = stepSizeInSeconds - overlapInSeconds;//20s
		for(int t = 0 ; t + stepSizeInSeconds < totalDuration; t += actualStep ) {			
			query(query,maxNumberOfResults,avoid,handler,t,stepSizeInSeconds);
		}
	}

	@Override
	public boolean hasResource(String resource) {
		int identifier = FileUtils.getIdentifier(resource);
		final OlafStorage db = getStorage();
		return db.getMetadata(identifier) != null;
	}

	@Override
	public boolean isStorageAvailable() {
		return true;
	}


	@Override
	public void printStorageStatistics() {
		final OlafStorage db = getStorage();
		db.printStatistics(true);
	}

	@Override
	public String resolve(String filename) {
		return "" + FileUtils.getIdentifier(filename);
	}
	
	private List<long[]> readFingerprintFile(String fingerprintFilePath) {
		List<long[]> prints = new ArrayList<>();
		try {
			OlafStorageFile fileDb = OlafStorageFile.getInstance();
			final File file = new File(fingerprintFilePath);
			FileReader fileReader = new FileReader(file);
			final BufferedReader reader = new BufferedReader(fileReader);
			String inputLine = reader.readLine();
			while (inputLine != null) {
				long[] data = fileDb.dataFromLine(inputLine);
				prints.add(data);
				inputLine = reader.readLine();
			}
			reader.close();
		} catch (final IOException i1) {
			System.err.println("Can't open file:" + fingerprintFilePath);
			i1.printStackTrace();
		}
		return prints;
	}

	/**
	 * Load cached fingerprints into the key value store
	 */
	public void load() {
		OlafStorage db = OlafStorageKV.getInstance();
		OlafStorage fileDb = OlafStorageFile.getInstance();
		
		String folder = Config.get(Key.OLAF_CACHE_FOLDER);
		folder = FileUtils.expandHomeDir(folder);
		
		List<String> tdbFiles =  FileUtils.glob(folder,".*.tdb", false);
		
		int index = 1;
		
		for(String fingerprintFilePath : tdbFiles) {
			
			int resourceIdentifier = Integer.valueOf(FileUtils.basename(fingerprintFilePath).replace(".tdb",""));
			
			if(null != db.getMetadata(resourceIdentifier)) {
				System.out.printf("%d/%d SKIPPED %s, db already contains resource %d\n",index,tdbFiles.size(),fingerprintFilePath,resourceIdentifier);
				continue;
			}
			
			List<long[]> fingerprints = readFingerprintFile(fingerprintFilePath);
			for(long[] fingerprintData : fingerprints) {
				db.addToStoreQueue(fingerprintData[0], (int) fingerprintData[1], (int) fingerprintData[2]);
			}
			
			String metaDataFilePath = FileUtils.combine(folder,String.format("%d_meta_data.txt", resourceIdentifier));
			if(FileUtils.exists(metaDataFilePath)) {
				db.processStoreQueue();
				
				OlafResourceMetadata metaData = fileDb.getMetadata(resourceIdentifier);
				db.storeMetadata(resourceIdentifier, metaData.path, (float) metaData.duration, metaData.numFingerprints);
				//FileUtils.rm(metaDataFilePath);
				//FileUtils.rm(fingerprintFilePath);
				System.out.printf("%d/%d Stored %d fingerprints and meta-data for resource %d \n",index,tdbFiles.size(),fingerprints.size(),resourceIdentifier);
			}else {
				db.clearStoreQueue();
				System.out.printf("%d/%d DID NOT STORE FINGERPRINTS: Could not find meta data file for %d, expected a file at: %s\n",index,tdbFiles.size(),resourceIdentifier,metaDataFilePath);
			}
			
			index++;
		}
	}
	
	private void addToMap(TreeMap<Integer,float[]> map,int t,int f,float m) {
		if(!map.containsKey(t)) {
			map.put(t, new float[Config.getInt(Key.OLAF_SIZE)/2]);
		}
		map.get(t)[f]=m;
	}

	public void print(String path, boolean sonicVisualizerOutput, boolean printOnlyEPs) {
		if(printOnlyEPs) {
			List<OlafEventPoint> eventPoints = toEventpoints(path);

			System.out.println("Time (step), Frequency (bin), Magnitude, Time (s), Frequency (Hz)");
			for(OlafEventPoint ep : eventPoints){
				System.out.printf("%d, %d, %.6f, %.6f, %.3f\n",ep.t, ep.f, ep.m,blocksToSeconds(ep.t),binToHz(ep.f));
			}
		} else if(sonicVisualizerOutput) {
			List<OlafFingerprint> prints = toFingerprints(path);
			TreeMap<Integer,float[]> timeIndexedSpectralPeaks = new TreeMap<>();
			for(OlafFingerprint print : prints) {
				addToMap(timeIndexedSpectralPeaks,print.t1,print.f1,print.m1);
				addToMap(timeIndexedSpectralPeaks,print.t2,print.f2,print.m2);
				addToMap(timeIndexedSpectralPeaks,print.t2,print.f2,print.m3);
			}
			float[] emptySpectrum = new float[Config.getInt(Key.OLAF_SIZE)/2];
			StringBuilder sb = new StringBuilder();
			for(int t = 0 ; t <= timeIndexedSpectralPeaks.lastKey();t++) {
				float[] spectrum = emptySpectrum;
				if(timeIndexedSpectralPeaks.containsKey(t))
					spectrum = timeIndexedSpectralPeaks.get(t);
				
				sb.append(blocksToSeconds(t)).append(",");
				for(int i = 0 ; i < spectrum.length ; i++) {
					sb.append(spectrum[i]).append(",");
				}
				sb.append("\n");
			}
			System.out.println(sb);
			
		}else {
			OlafStorageFile db = OlafStorageFile.getInstance();
			int resourceID = FileUtils.getIdentifier(path);
			List<OlafFingerprint> prints = toFingerprints(path);
			for(OlafFingerprint print : prints) {
				long hash = print.hash();			
				int printT1 = print.t1;
				db.addToStoreQueue(hash, resourceID, printT1);
			}
			String printString = db.storeQueueToString();
			System.out.print(printString);
		}
		
	}

	@Override
	public void clear() {
		getStorage().clear();
	}

	@Override
	public String metadata(String path) {
		return metadataByIdentifier(FileUtils.getIdentifier(path));
	}

	/**
	 * Look up the stored identity directly; renamed paths need not hash to that identity.
	 * @param identifier the resource ID returned by a query
	 * @return formatted metadata, or null when the resource no longer exists
	 */
	public String metadataByIdentifier(long identifier) {
		OlafResourceMetadata metaData = getStorage().getMetadata(identifier);
		if (metaData == null) return null;
		return String.format(Locale.ROOT, "%d ; %s ; %.3f (s) ; %d (#) ; %.3f (#/s)",metaData.identifier,metaData.path,metaData.duration,metaData.numFingerprints,metaData.printsPerSecond());
	}
}
