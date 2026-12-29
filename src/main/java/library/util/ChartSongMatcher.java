package library.util;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Finds the song a chart entry (Vato's Cuntdown, TRL) is about when the names are not written the same way:
 * punctuation and accents, "Artist ft X - Title" against "Artist - Title (feat. X)", extra text in brackets,
 * "2" / "to", "Pt. II" / "Part 2", joint artists in another order, and one-letter typos.
 * Only one side may be loose at a time (a typo in the artist needs the exact title and the other way round), and a
 * remix, live or other version is never taken for the original.
 */
public final class ChartSongMatcher {

    /** A song that can be matched. Featured names may be empty; names credited in the title are read from it. */
    public record Song(int id, String artist, String title, Collection<String> featured) {
    }

    /** The best songs for an entry: more than one id when they fit equally well. Loose = the names really differ. */
    public record Match(List<Integer> songIds, boolean loose) {
    }

    private static final Pattern BRACKETS = Pattern.compile("[(\\[]([^()\\[\\]]*)[)\\]]");
    private static final Pattern CREDIT_IN_BRACKETS = Pattern.compile(
            "(?:^\\s*(?:with|w/)|\\b(?:featuring|feat|ft)\\b\\.?|\\bf/)\\s*(.*)$", Pattern.CASE_INSENSITIVE);
    private static final Pattern CREDIT_IN_TITLE = Pattern.compile(
            "\\s(?:featuring\\s|feat\\b\\.?|ft\\b\\.?|f/)\\s*(.+)$", Pattern.CASE_INSENSITIVE);
    private static final Pattern CREDIT_IN_ARTIST = Pattern.compile(
            "\\s+(?:featuring\\s|feat\\b\\.?|ft\\b\\.?|f/|f\\.\\s|with\\s|w/|vs\\b\\.?)\\s*", Pattern.CASE_INSENSITIVE);
    private static final Pattern NAME_SEPARATOR = Pattern.compile("\\s*[,&+/]\\s*|\\s+(?:and|y|x)\\s+", Pattern.CASE_INSENSITIVE);

    /** Bracketed words that make it another recording. */
    private static final Set<String> VERSION_WORDS = Set.of("remix", "rmx", "live", "acoustic", "unplugged", "instrumental",
            "karaoke", "demo", "alternate", "alternative", "cover", "reprise", "interlude", "medley", "mashup", "spanish",
            "vivo", "espanol", "spanglish", "acapella", "acappella");
    /** Bracketed words that say nothing about which song it is. */
    private static final Set<String> NEUTRAL_WORDS = Set.of("version", "radio", "album", "single", "original", "edit", "mix",
            "main", "explicit", "clean", "english", "performance", "video", "remastered", "remaster", "bonus", "track");
    private static final Map<String, String> SAME_WORDS = Map.ofEntries(
            Map.entry("you", "u"), Map.entry("are", "r"), Map.entry("to", "2"), Map.entry("too", "2"),
            Map.entry("two", "2"), Map.entry("for", "4"), Map.entry("four", "4"), Map.entry("one", "1"),
            Map.entry("and", "n"), Map.entry("luv", "love"), Map.entry("thru", "through"),
            Map.entry("tonite", "tonight"), Map.entry("2nite", "tonight"), Map.entry("pt", "part"),
            Map.entry("wanna", "want2"), Map.entry("gonna", "going2"), Map.entry("da", "the"), Map.entry("tha", "the"));
    private static final Map<String, String> ROMAN_PARTS = Map.of("i", "1", "ii", "2", "iii", "3", "iv", "4", "v", "5");
    private static final Set<String> NEGATIONS = Set.of("not", "no", "never", "dont", "cant", "wont", "aint", "isnt",
            "didnt", "doesnt", "couldnt", "wouldnt", "shouldnt", "without");

    private static final int SHORTEST_TYPO_TITLE = 7;
    private static final int SHORTEST_TYPO_NAME = 6;
    private static final int LONG_NAME = 12;

    private enum ArtistFit { NONE, LOOSE, SHARED, SAME }

    private record Name(String key, List<String> words) {
    }

    private record Credit(String wholeArtist, List<Name> leads, List<Name> featured) {
        List<Name> everyone() {
            List<Name> names = new ArrayList<>(leads);
            names.addAll(featured);
            return names;
        }
    }

    /** Base = without the brackets, full = with their meaningful words; part = the number of a "Part 2" title. */
    private record Title(String base, String full, String extra, Set<String> versions, String part, long negations) {
    }

    private record Entry(int id, String literal, Credit credit, Title title) {
    }

    private final Map<String, List<Entry>> byTitle = new HashMap<>();
    private final Map<String, List<Entry>> byArtist = new HashMap<>();

    public ChartSongMatcher(Collection<Song> songs) {
        for (Song song : songs) {
            Entry entry = parse(song.id(), song.artist(), song.title(), song.featured());
            if (entry == null) continue;
            Set<String> titleKeys = new HashSet<>(List.of(entry.title().base(), entry.title().full()));
            titleKeys.forEach(key -> byTitle.computeIfAbsent(key, ignored -> new ArrayList<>()).add(entry));
            Set<String> artistKeys = keys(entry.credit().leads());
            artistKeys.add(entry.credit().wholeArtist());
            artistKeys.forEach(key -> byArtist.computeIfAbsent(key, ignored -> new ArrayList<>()).add(entry));
        }
    }

    /** The songs that fit an entry best, or null when none is a safe match. */
    public Match match(String artist, String title) {
        Entry entry = parse(0, artist, title, List.of());
        if (entry == null) return null;
        Set<Entry> candidates = new LinkedHashSet<>(byTitle.getOrDefault(entry.title().base(), List.of()));
        candidates.addAll(byTitle.getOrDefault(entry.title().full(), List.of()));
        // An artist the library has under this very name is never taken for a similar one (Nelly / Nelly Furtado)
        boolean knownArtist = byArtist.containsKey(entry.credit().wholeArtist())
                || byArtist.containsKey(entry.credit().leads().getFirst().key());

        int bestScore = 0;
        boolean loose = false;
        List<Integer> best = new ArrayList<>();
        for (Entry song : candidates) {
            ArtistFit fit = artistFit(entry.credit(), song.credit(), knownArtist);
            int score = fit == ArtistFit.NONE ? 0 : score(entry, song, fit);
            if (score == 0 || score < bestScore) continue;
            if (score > bestScore) best.clear();
            bestScore = score;
            loose = fit != ArtistFit.SAME;
            best.add(song.id());
        }
        return best.isEmpty() ? matchTypo(entry) : new Match(List.copyOf(best), loose);
    }

    private static int score(Entry entry, Entry song, ArtistFit fit) {
        Title wanted = entry.title();
        Title title = song.title();
        if (!samePart(wanted.part(), title.part())) return 0;
        boolean sameFullTitle = wanted.full().equals(title.full());
        if (!sameFullTitle && !wanted.extra().isEmpty() && !title.extra().isEmpty()) return 0;

        List<Name> wantedGuests = guestsBesides(song, entry);
        List<Name> songGuests = song.credit().featured();
        long sharedGuests = wantedGuests.stream().filter(guest -> credits(song.credit(), guest)).count();
        if (!entry.credit().featured().isEmpty() && !songGuests.isEmpty() && sharedGuests == 0) return 0;

        // A remix stands for the entry only when it has the guest the entry credits and nothing else says remix
        boolean guestRemix = wanted.versions().isEmpty() && title.versions().equals(Set.of("remix")) && sharedGuests > 0;
        if (!wanted.versions().equals(title.versions()) && !guestRemix) return 0;

        int score = fit.ordinal() * 1000 + (sameFullTitle ? 200 : 100);
        score += (int) (300 * sharedGuests / Math.max(1, wantedGuests.size()));
        if (guestRemix) score -= 150;
        if (entry.literal().equals(song.literal())) score += 50;
        // Everything else equal, the version that credits the fewest people the entry does not mention
        score -= (int) Math.min(40, 10 * Math.max(0, songGuests.size() - sharedGuests));
        return score;
    }

    /** Everyone the entry credits besides the song's own artists; a joint artist counts too (Doja Cat & Tyga). */
    private static List<Name> guestsBesides(Entry song, Entry entry) {
        Set<String> songLeads = keys(song.credit().leads());
        List<Name> guests = new ArrayList<>(entry.credit().featured());
        entry.credit().leads().stream().skip(1).filter(lead -> !songLeads.contains(lead.key())).forEach(guests::add);
        return guests;
    }

    /**
     * Same artist, title off by a letter or two ("Muzik" / "Musik"). Numbers and "can" / "can't" must agree, and so must
     * a guest when the entry has any.
     */
    private Match matchTypo(Entry entry) {
        Title wanted = entry.title();
        Set<Entry> candidates = new LinkedHashSet<>(byArtist.getOrDefault(entry.credit().wholeArtist(), List.of()));
        candidates.addAll(byArtist.getOrDefault(entry.credit().leads().getFirst().key(), List.of()));
        int bestDistance = Integer.MAX_VALUE;
        int bestScore = 0;
        List<Integer> best = new ArrayList<>();
        for (Entry song : candidates) {
            Title title = song.title();
            int distance = typoDistance(wanted.base(), title.base(), SHORTEST_TYPO_TITLE);
            if (distance == Integer.MAX_VALUE || distance > bestDistance) continue;
            if (wanted.negations() != title.negations() || !digits(wanted.base()).equals(digits(title.base()))) continue;
            List<Name> guests = guestsBesides(song, entry);
            if (!guests.isEmpty() && guests.stream().noneMatch(guest -> credits(song.credit(), guest))) continue;
            int score = score(entry, song, ArtistFit.SAME);
            if (score == 0 || distance == bestDistance && score < bestScore) continue;
            if (distance < bestDistance || score > bestScore) best.clear();
            bestDistance = distance;
            bestScore = score;
            best.add(song.id());
        }
        return best.isEmpty() ? null : new Match(List.copyOf(best), true);
    }

    // ------------------------------------------------------------------ artists

    private static ArtistFit artistFit(Credit wanted, Credit song, boolean knownArtist) {
        Name lead = wanted.leads().getFirst();
        Name songLead = song.leads().getFirst();
        boolean bothJoint = wanted.leads().size() > 1 && song.leads().size() > 1;
        if (wanted.wholeArtist().equals(song.wholeArtist()) || !bothJoint && lead.key().equals(songLead.key())
                || keys(wanted.leads()).equals(keys(song.leads()))) {
            return ArtistFit.SAME;
        }
        Set<String> sharedLeads = keys(wanted.leads());
        sharedLeads.retainAll(keys(song.leads()));
        Set<String> shared = keys(wanted.everyone());
        shared.retainAll(keys(song.everyone()));
        if (!sharedLeads.isEmpty() || shared.size() > 1) return ArtistFit.SHARED;
        if (!knownArtist && (similarNames(lead, songLead)
                || similarNames(name(wanted.wholeArtist()), name(song.wholeArtist())))) {
            return ArtistFit.LOOSE;
        }
        return ArtistFit.NONE;
    }

    private static boolean credits(Credit song, Name guest) {
        return song.everyone().stream().anyMatch(name -> similarNames(name, guest)
                || Math.min(name.key().length(), guest.key().length()) >= 4
                && (name.key().startsWith(guest.key()) || guest.key().startsWith(name.key())));
    }

    /**
     * A typo, a name cut short at either end (Pharrell / Pharrell Williams, Jeezy / Young Jeezy) or a last name down
     * to its initial (Bobby V / Bobby Valentino).
     */
    private static boolean similarNames(Name a, Name b) {
        if (a.key().equals(b.key())) return true;
        if (typoDistance(a.key(), b.key(), SHORTEST_TYPO_NAME) != Integer.MAX_VALUE) return true;
        Name shorter = a.words().size() <= b.words().size() ? a : b;
        Name longer = shorter == a ? b : a;
        int words = shorter.words().size();
        if (words == 0) return false;
        if (words < longer.words().size()) {
            int extra = longer.words().size() - words;
            return shorter.key().length() >= 4 && (longer.words().subList(0, words).equals(shorter.words())
                    || longer.words().subList(extra, words + extra).equals(shorter.words()));
        }
        String lastA = a.words().getLast();
        String lastB = b.words().getLast();
        return words > 1 && a.words().subList(0, words - 1).equals(b.words().subList(0, words - 1))
                && Math.min(lastA.length(), lastB.length()) == 1 && lastA.charAt(0) == lastB.charAt(0);
    }

    private static Set<String> keys(List<Name> names) {
        Set<String> keys = new HashSet<>();
        names.forEach(name -> keys.add(name.key()));
        return keys;
    }

    private static Name name(String text) {
        String plain = StringNormalizer.stripAccents(text.toLowerCase(Locale.ROOT))
                .replace("$", "s").replace("\u00B0", " degrees")
                .replaceAll("(?<=\\p{L})!(?=\\p{L})", "i")
                .replace("&", " and ").replaceAll("\\s+y\\s+", " and ");
        List<String> words = words(plain);
        if (words.size() > 1 && words.getFirst().equals("the")) words = words.subList(1, words.size());
        return new Name(String.join("", words), words);
    }

    private static List<Name> names(String text) {
        List<Name> names = new ArrayList<>();
        for (String part : NAME_SEPARATOR.split(text)) {
            Name name = name(part);
            if (!name.key().isEmpty()) names.add(name);
        }
        return names;
    }

    // ------------------------------------------------------------------ parsing

    private static Entry parse(int id, String artist, String title, Collection<String> featured) {
        if (artist == null || title == null) return null;
        List<Name> guests = new ArrayList<>();
        String[] credited = CREDIT_IN_ARTIST.split(artist.trim(), 2);
        List<Name> leads = names(credited[0]);
        Title parsedTitle = parseTitle(title, guests);
        if (leads.isEmpty() || parsedTitle == null) return null;
        if (credited.length > 1) guests.addAll(names(credited[1]));
        featured.forEach(guest -> guests.add(name(guest)));

        Set<String> seen = keys(leads);
        guests.removeIf(guest -> guest.key().isEmpty() || !seen.add(guest.key()));
        return new Entry(id, (artist.trim() + "||" + title.trim()).toLowerCase(Locale.ROOT),
                new Credit(name(credited[0]).key(), leads, guests), parsedTitle);
    }

    private static Title parseTitle(String title, List<Name> guests) {
        StringBuilder base = new StringBuilder();
        List<String> extra = new ArrayList<>();
        StringBuilder withExtra = new StringBuilder();
        Set<String> versions = new HashSet<>();
        Matcher brackets = BRACKETS.matcher(title);
        int from = 0;
        while (brackets.find()) {
            String before = title.substring(from, brackets.start());
            base.append(before).append(' ');
            withExtra.append(before).append(' ');
            from = brackets.end();
            String inside = brackets.group(1);
            Matcher credit = CREDIT_IN_BRACKETS.matcher(inside);
            if (credit.find()) {
                guests.addAll(names(credit.group(1)));
                inside = inside.substring(0, credit.start());
            }
            for (String word : titleWords(inside)) {
                if (VERSION_WORDS.contains(word)) {
                    versions.add(word.equals("rmx") ? "remix" : word);
                } else if (!NEUTRAL_WORDS.contains(word)) {
                    extra.add(word);
                    withExtra.append(word).append(' ');
                }
            }
        }
        String rest = title.substring(from);
        Matcher credit = CREDIT_IN_TITLE.matcher(rest);
        if (credit.find()) {
            guests.addAll(names(credit.group(1)));
            rest = rest.substring(0, credit.start());
        }
        List<String> baseWords = titleWords(base.append(rest).toString());
        List<String> fullWords = titleWords(withExtra.append(rest).toString());
        if (fullWords.isEmpty()) return null;
        String full = String.join("", fullWords);
        return new Title(baseWords.isEmpty() ? full : String.join("", baseWords), full, String.join("", extra), versions,
                partOf(fullWords), fullWords.stream().filter(NEGATIONS::contains).count());
    }

    private static List<String> titleWords(String text) {
        List<String> words = words(StringNormalizer.stripAccents(text.toLowerCase(Locale.ROOT)).replace("&", " and "));
        List<String> result = new ArrayList<>();
        for (String word : words) {
            boolean afterPart = !result.isEmpty() && result.getLast().equals("part");
            result.add(afterPart && ROMAN_PARTS.containsKey(word) ? ROMAN_PARTS.get(word) : SAME_WORDS.getOrDefault(word, word));
        }
        if (result.size() > 1 && result.getFirst().equals("the")) result.removeFirst();
        return result;
    }

    /** Letters and digits only; an apostrophe joins (don't = dont), anything else separates. */
    private static List<String> words(String text) {
        String clean = text.replaceAll("['\u2018\u2019`\u00B4]", "").replaceAll("[^\\p{L}\\p{N}]+", " ").trim();
        return clean.isEmpty() ? List.of() : List.of(clean.split(" "));
    }

    private static String partOf(List<String> words) {
        int index = words.indexOf("part");
        return index >= 0 && index + 1 < words.size() && words.get(index + 1).matches("\\d+") ? words.get(index + 1) : "";
    }

    /** "Song" may stand for part 1, never for part 2. */
    private static boolean samePart(String a, String b) {
        return a.equals(b) || (a.isEmpty() || b.isEmpty()) && (a + b).equals("1");
    }

    private static String digits(String text) {
        return text.replaceAll("\\D", "");
    }

    /** Letters apart, or MAX_VALUE when too many for the length: 1 from the shortest length on, 2 for long names. */
    private static int typoDistance(String a, String b, int shortest) {
        int length = Math.min(a.length(), b.length());
        if (length < shortest) return Integer.MAX_VALUE;
        int allowed = length >= LONG_NAME ? 2 : 1;
        if (Math.abs(a.length() - b.length()) > allowed) return Integer.MAX_VALUE;
        int[] previous = new int[b.length() + 1];
        int[] current = new int[b.length() + 1];
        for (int j = 0; j <= b.length(); j++) previous[j] = j;
        for (int i = 1; i <= a.length(); i++) {
            current[0] = i;
            for (int j = 1; j <= b.length(); j++) {
                int change = a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1;
                current[j] = Math.min(Math.min(current[j - 1], previous[j]) + 1, previous[j - 1] + change);
            }
            int[] swap = previous;
            previous = current;
            current = swap;
        }
        return previous[b.length()] <= allowed ? previous[b.length()] : Integer.MAX_VALUE;
    }
}
