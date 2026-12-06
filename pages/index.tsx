// The search page, the app's home page ("/"). Kept deliberately plain: one
// search box, a sentence saying what was found, and one card per page with an
// "Read this page" button. Everything else sits behind "More options".
import Head from "next/head";
import Link from "next/link";
import { useRouter } from "next/router";
import type { KeyboardEvent, ReactNode } from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { CsvColumnPicker, useCsvColumns } from "@/components/CsvColumnPicker";
import { DownloadDeliveryDialog, type DeliveryMode } from "@/components/DownloadDeliveryDialog";
import { LightTableIcon } from "@/components/LightTableIcon";
import { ExportActions, Sheet, Stepper } from "@/components/Sheet";
import { PdfPageDialog, type PdfDialogTarget } from "@/components/PdfPageDialog";
import { EXPORT_ENDPOINTS, EXPORT_INFO, MORE_EXPORT_DETAILS, SearchExportDialog, suggestFileName, usesCsvColumns, type ExportFormat } from "@/components/SearchExportDialog";
import { downloadBlob, fileSafe, filenameFromResponse } from "@/lib/download-file";
import { prepareRow, rankRows } from "@/lib/granth-name-search";
import { parseGranthPageInput, pdfPagesForGranthPages } from "@/lib/granth-pages";
import {
  OCR_SEARCH_MODE_OPTIONS,
  type OCRSearchMode,
  type OCRSearchModes,
  type OCRSearchScript,
  type OCRSearchScripts,
  findOCRSearchMatchesForQueries,
  normalizeOCRSearchQueries,
  parseOCRSearchModes,
  searchModeList,
  joinSearchModes,
  parseOCRSearchScripts,
} from "@/lib/ocr-search";
import {
  DEFAULT_CONTEXT_PAGE_RADIUS,
  MAX_CONTEXT_PAGE_RADIUS,
  expandPagesWithContext,
  normalizeContextPageRadius,
} from "@/lib/page-context";
import { KOSHES } from "@/lib/koshes.mjs";
import {
  type CompoundWord,
  type QueryFormsWord,
  composeQueries,
  defaultParts,
  formsFromList,
  isRomanQuery,
  partQueries,
  partsFromList,
} from "@/lib/search-query";
import {
  type SearchRequest,
  type SearchScope,
  DEFAULT_MATCH_MODE,
  buildSearchUrl,
  modeSearchesParts,
  parseSearchUrl,
  resolveGranthValues,
  sameIds,
} from "@/lib/search-url";
import { AppNav } from "@/components/AppNav";
import { PhotoTextButton, photoWords } from "@/components/PhotoText";

type SearchOccurrence = { snippet: string; matchStart: number; matchEnd: number; text: string };

type SearchResult = {
  granth_key?: string;
  custom_id: string;
  pdf_name: string;
  pdf_url: string;
  page_number: number;
  snippet: string;
  occurrences?: SearchOccurrence[];
  occurrence_count?: number;
  verified?: boolean;
  csv_url?: string | null;
  source_rel_path?: string;
  source_page_number?: number;
  /** The number printed on the page in the book, when known. */
  printed_page?: string | null;
  matched_queries?: string[];
};

type SearchMatchPage = { page_number: number; printed_page: string | null; occurrence_count: number; snippet: string };

type SearchMatchPreview = {
  custom_id: string;
  pdf_name: string;
  pdf_url: string;
  cover_page: number;
  pages: SearchMatchPage[];
  total_matched_pages: number;
  /** PDF pages in the book. */
  page_count?: number;
  /** [PDF page, printed page] for every page of the book whose printed number is known. */
  printed_pages?: Array<[number, string]>;
  truncated?: boolean;
  max_download_pages: number;
  match_mode: OCRSearchModes;
  queries?: string[];
};

type DownloadPreviewState = {
  result: SearchResult;
  title: string;
  /** The book's number ("300"), for the suggested file name; "" when it has none. */
  bookNo: string;
  query: string;
  queries: string[];
  matchMode: OCRSearchModes;
  scripts: OCRSearchScripts;
  loading: boolean;
  downloading: boolean;
  error: string | null;
  notice: string | null;
  preview: SearchMatchPreview | null;
  selectedPages: number[];
  contextPages: number;
  /** Granth page numbers the reader typed to choose pages by. */
  granthPagesInput: string;
  /** What choosing by granth page found, or null before it is used. */
  granthPagesNote: string | null;
};

type GranthOption = {
  custom_id: string;
  key: string;
  granth_key: string;
  kind: "pdf" | "text";
  display_name: string;
  title: string;
  native_title: string;
  part: string | null;
  series: string | null;
  author: string | null;
  book_number: string | null;
  page_count: number | null;
  source_name: string;
};

type SearchSummary = {
  total: number;
  /** Hit pages the result list pages through (the index's count past the check cap). */
  listTotal: number;
  /** A full count is running in the background for a total marked "+". */
  counting: boolean;
  /** A word too short for "anywhere inside a word" was searched as all its forms. */
  modeFellBack?: boolean;
  /** Too common a word for an exact count (the server refuses past 20,000 index pages). */
  tooBroad?: boolean;
  totalIsExact: boolean;
  occurrences: number;
  occurrencesExact: boolean;
  scannedPages: number;
  scanCap: number;
  formCounts: Array<{ form: string; count: number }>;
  page: number;
  queries: string[];
  scripts: OCRSearchScripts;
  matchMode: OCRSearchModes;
  scopeLabel: string;
  granthIds: string[];
  missingGranths: string[];
};


type Phase = "idle" | "spellings" | "searching" | "done";

const RESULTS_PER_PAGE = 20;
// The API caps a scoped search at this many granths.
const MAX_SELECTED_GRANTHS = 250;
const PICKER_LIMIT = 200;
const SCRIPT_LABELS: Record<OCRSearchScript, string> = { devanagari: "Devanagari", gujarati: "Gujarati" };
const nf = new Intl.NumberFormat("en-IN");
// The match modes in everyday words.
const PLAIN_MODE_LABELS: Record<OCRSearchMode, string> = {
  sanskrit_forms: "The word and all its forms",
  exact_word: "Only this exact word",
  begins_with: "Words starting with it",
  ends_with: "Words ending with it",
  contains: "Anywhere inside a word",
};

/** The chosen Find option(s) in everyday words: "The word and all its forms + Anywhere inside a word". */
function plainModeLabel(modes: OCRSearchModes) {
  return searchModeList(modes).map((mode) => PLAIN_MODE_LABELS[mode]).join(" + ");
}

function isValidHttpUrl(value: string | null | undefined) {
  try {
    const url = new URL(String(value || ""));
    return url.protocol === "http:" || url.protocol === "https:";
  } catch {
    return false;
  }
}

/** A granth's short key when it is a book number; hash keys ("g6f79…") mean nothing to a reader. */
const DB_UNAVAILABLE = "The library did not answer just now.";

/** An error a reader can act on: a dropped database connection is not worth its raw text. */
function readableError(error: unknown) {
  const message = error instanceof Error ? error.message : String(error);
  return /turso|pipeline|socket hang up|ECONN|ETIMEDOUT|fetch failed|network/i.test(message) ? DB_UNAVAILABLE : message;
}

function bookNo(key: string | undefined) {
  return key && !/^g[0-9a-f]{6,}$/.test(key) ? key : "";
}

/** The found word and a little of its line, magnified, so the exact form reads at a glance. */
function Loupe({ occurrence }: { occurrence: SearchOccurrence }) {
  const { snippet, matchStart, matchEnd } = occurrence;
  return (
    <div className="ltLoupe" aria-hidden="true">
      <span className="ltLoupeSide isBefore">
        <span>{snippet.slice(Math.max(0, matchStart - 24), matchStart)}</span>
      </span>
      <mark className="ltRing">{snippet.slice(matchStart, matchEnd)}</mark>
      <span className="ltLoupeSide">
        <span>{snippet.slice(matchEnd, matchEnd + 24)}</span>
      </span>
    </div>
  );
}

function plural(n: number, one: string, many = `${one}s`) {
  return `${nf.format(n)} ${n === 1 ? one : many}`;
}

/** One grease-pencil ring around the text between start and end. */
function Ringed({ text, start, end }: { text: string; start: number; end: number }) {
  const a = Math.max(0, Math.min(start, text.length));
  const b = Math.max(a, Math.min(end, text.length));
  if (b <= a) return <>{text}</>;
  return (
    <>
      {text.slice(0, a)}
      <mark className="ltRing">{text.slice(a, b)}</mark>
      {text.slice(b)}
    </>
  );
}

function ringAll(text: string, queries: string[], mode: OCRSearchModes, scripts: OCRSearchScripts): ReactNode {
  const matches = findOCRSearchMatchesForQueries(text, queries, mode, scripts);
  if (!text || matches.length === 0) return text;
  const parts: ReactNode[] = [];
  let cursor = 0;
  matches.forEach((match, index) => {
    if (match.start > cursor) parts.push(text.slice(cursor, match.start));
    parts.push(
      <mark key={`${match.start}_${index}`} className="ltRing">
        {text.slice(match.start, match.end)}
      </mark>
    );
    cursor = match.end;
  });
  if (cursor < text.length) parts.push(text.slice(cursor));
  return parts;
}

export default function SearchPage() {
  const router = useRouter();
  const inputRef = useRef<HTMLInputElement>(null);

  // ---------------------------------------------------------------- form
  const [q, setQ] = useState("");
  // Words read from a photo, to tap the one to search (15 Nov 2026).
  const [photoPicks, setPhotoPicks] = useState<string[]>([]);
  const [searchMode, setSearchMode] = useState<OCRSearchModes>(DEFAULT_MATCH_MODE);
  // The option ticked last, so a third tick replaces the older of the two.
  const lastTickedModeRef = useRef<OCRSearchMode | null>(null);
  const toggleSearchMode = (mode: OCRSearchMode) => {
    const on = searchModeList(searchMode);
    if (on.includes(mode)) {
      // the only one ticked stays: a search always has a Find option
      if (on.length > 1) setSearchMode(joinSearchModes(on.filter((m) => m !== mode)));
      return;
    }
    const kept = on.length < 2 ? on : on.filter((m) => m === lastTickedModeRef.current);
    lastTickedModeRef.current = mode;
    setSearchMode(joinSearchModes([...(kept.length ? kept : on.slice(-1)), mode]));
  };
  const [scriptOn, setScriptOn] = useState<Record<OCRSearchScript, boolean>>({ devanagari: true, gujarati: false });
  const [scope, setScope] = useState<SearchScope>("all");
  // Kept while switching to "All granths" and back, so a selection is never lost.
  const [selectedIds, setSelectedIds] = useState<string[]>([]);
  const [nameFilter, setNameFilter] = useState("");
  const [pickerOpen, setPickerOpen] = useState(false);
  // Phones show the match settings as one summary line until opened.
  const [settingsOpen, setSettingsOpen] = useState(false);

  // Spellings for a romanised query, per word, from /api/query-forms.
  const [formsWords, setFormsWords] = useState<QueryFormsWord[] | null>(null);
  const [formsFor, setFormsFor] = useState("");
  const [chosenForms, setChosenForms] = useState<string[][]>([]);
  const [formsError, setFormsError] = useState<string | null>(null);
  const formsCacheRef = useRef(new Map<string, QueryFormsWord[]>());
  // Forms named in a link, applied once the spellings for its query arrive.
  const pendingFormsRef = useRef<string[] | null>(null);

  // The words a compound query is made of, from /api/compound-parts, and the
  // ones chosen to be searched with it.
  const [compoundWords, setCompoundWords] = useState<CompoundWord[] | null>(null);
  const [compoundFor, setCompoundFor] = useState("");
  const [chosenParts, setChosenParts] = useState<string[]>([]);
  const partsCacheRef = useRef(new Map<string, CompoundWord[]>());
  const pendingPartsRef = useRef<string[] | null>(null);

  // ---------------------------------------------------------------- results
  const [results, setResults] = useState<SearchResult[]>([]);
  const [summary, setSummary] = useState<SearchSummary | null>(null);
  const [phase, setPhase] = useState<Phase>("idle");
  const [error, setError] = useState<string | null>(null);
  const [lastRequest, setLastRequest] = useState<SearchRequest | null>(null);
  // The signed-in reader's recent searches, kept on the server, shown on the first step.
  const [recents, setRecents] = useState<Array<{ id: number; query: string; url: string; label: string | null }>>([]);
  const loadRecents = useCallback(() => {
    fetch("/api/search-history")
      .then((res) => (res.ok ? res.json() : { items: [] }))
      .then((json: { items?: Array<{ id: number; query: string; url: string; label: string | null }> }) => setRecents(json.items ?? []))
      .catch(() => setRecents([]));
  }, []);
  useEffect(() => {
    loadRecents();
  }, [loadRecents]);
  const [expandedPages, setExpandedPages] = useState<Set<string>>(new Set());
  const searchSeqRef = useRef(0);
  /** Re-runs the background exact count of the last search, when it failed. */
  const countRetryRef = useRef<(() => Promise<void>) | null>(null);

  // ---------------------------------------------------------------- catalog
  const [granthOptions, setGranthOptions] = useState<GranthOption[]>([]);
  const [granthAliases, setGranthAliases] = useState<Record<string, string>>({});
  const [loadingGranths, setLoadingGranths] = useState(true);
  const [granthLoadError, setGranthLoadError] = useState<string | null>(null);
  const [linkWarning, setLinkWarning] = useState<string | null>(null);

  // ---------------------------------------------------------------- dialogs
  const [pdfTarget, setPdfTarget] = useState<PdfDialogTarget | null>(null);
  const [downloadPreview, setDownloadPreview] = useState<DownloadPreviewState | null>(null);
  const [deliveryFormat, setDeliveryFormat] = useState<ExportFormat | null>(null);
  const [csvColumns, setCsvColumns] = useCsvColumns();
  const [exportDialogOpen, setExportDialogOpen] = useState(false);
  const previewCacheRef = useRef(new Map<string, SearchMatchPreview>());

  const loading = phase === "spellings" || phase === "searching";
  const roman = isRomanQuery(q.trim());
  const scripts: OCRSearchScripts = parseOCRSearchScripts(
    (Object.keys(scriptOn) as OCRSearchScript[]).filter((script) => scriptOn[script])
  );

  useEffect(() => {
    let active = true;
    (async () => {
      try {
        const res = await fetch("/api/search-granths");
        const json = (await res.json()) as { items?: GranthOption[]; aliases?: Record<string, string>; error?: string };
        if (!res.ok) throw new Error(json.error || `Failed to load granths (${res.status})`);
        if (!active) return;
        setGranthOptions(json.items ?? []);
        setGranthAliases(json.aliases ?? {});
        setGranthLoadError(null);
      } catch (e) {
        if (active) setGranthLoadError(e instanceof Error ? e.message : String(e));
      } finally {
        if (active) setLoadingGranths(false);
      }
    })();
    return () => {
      active = false;
    };
  }, []);

  const optionById = useMemo(() => new Map(granthOptions.map((row) => [row.custom_id, row])), [granthOptions]);
  const keyById = useMemo(() => new Map(granthOptions.map((row) => [row.custom_id, row.key])), [granthOptions]);
  const optionByGranthKey = useMemo(() => new Map(granthOptions.map((row) => [row.granth_key, row])), [granthOptions]);

  // The picker ranks names the way the library page does: across scripts and
  // spellings ("acharang" finds आचारांग), and a bare number finds that book.
  const preparedOptions = useMemo(
    () =>
      granthOptions.map((row) =>
        prepareRow({
          source: row.kind === "pdf" ? row.source_name : `${row.granth_key} ${row.source_name}`,
          extra: `${row.key} ${row.title} ${row.native_title} ${row.series ?? ""}`,
          titles: [row.title, row.native_title],
        })
      ),
    [granthOptions]
  );
  const sortedOptions = useMemo(
    () => [...granthOptions].sort((a, b) => a.key.localeCompare(b.key, "en", { numeric: true, sensitivity: "base" })),
    [granthOptions]
  );
  const filteredOptions = useMemo(() => {
    const term = nameFilter.trim();
    if (!term) return sortedOptions;
    return rankRows(preparedOptions, term).map((index) => granthOptions[index]);
  }, [granthOptions, nameFilter, preparedOptions, sortedOptions]);

  // ---------------------------------------------------------------- spellings
  const loadForms = useCallback(async (text: string) => {
    const key = text.trim();
    const cached = formsCacheRef.current.get(key);
    if (cached) return cached;
    const res = await fetch(`/api/query-forms?q=${encodeURIComponent(key)}`);
    const json = (await res.json()) as { words?: QueryFormsWord[]; error?: string };
    if (!res.ok) throw new Error(json.error || `Could not read the spellings (${res.status})`);
    const words = json.words ?? [];
    formsCacheRef.current.set(key, words);
    return words;
  }, []);

  useEffect(() => {
    const text = q.trim();
    if (!isRomanQuery(text)) {
      setFormsWords(null);
      setFormsFor("");
      setChosenForms([]);
      setFormsError(null);
      return;
    }
    let active = true;
    const timer = window.setTimeout(async () => {
      try {
        const words = await loadForms(text);
        if (!active) return;
        const pending = pendingFormsRef.current;
        pendingFormsRef.current = null;
        setFormsWords(words);
        setFormsFor(text);
        setChosenForms(formsFromList(words, pending));
        setFormsError(null);
      } catch (e) {
        if (active) setFormsError(e instanceof Error ? e.message : String(e));
      }
    }, formsCacheRef.current.has(text) ? 0 : 260);
    return () => {
      active = false;
      window.clearTimeout(timer);
    };
  }, [q, loadForms]);

  function toggleForm(wordIndex: number, form: string) {
    setChosenForms((prev) =>
      prev.map((forms, index) => {
        if (index !== wordIndex) return forms;
        if (!forms.includes(form)) return [...forms, form];
        // A word always keeps at least one spelling.
        return forms.length > 1 ? forms.filter((f) => f !== form) : forms;
      })
    );
  }

  const loadParts = useCallback(async (text: string) => {
    const key = text.trim();
    const cached = partsCacheRef.current.get(key);
    if (cached) return cached;
    const res = await fetch(`/api/compound-parts?q=${encodeURIComponent(key)}`);
    const json = (await res.json()) as { words?: CompoundWord[]; error?: string };
    if (!res.ok) throw new Error(json.error || `Could not split the word (${res.status})`);
    const words = json.words ?? [];
    partsCacheRef.current.set(key, words);
    return words;
  }, []);

  /** The strings a request is searched as, reading the spellings and compound parts if needed. */
  async function queriesFor(request: SearchRequest) {
    let base: string[];
    let forms: string[] | null = null;
    if (!isRomanQuery(request.q)) base = normalizeOCRSearchQueries(request.q);
    else {
      const chosen = formsFromList(await loadForms(request.q), request.forms);
      base = composeQueries(chosen);
      forms = chosen.flat();
    }
    // Only "the word and all its forms" adds the compound's parts; "only this exact word" (and the
    // other modes) search the whole word as typed: भवमल stays भवमल, never भव + मल.
    if (!base.length || !modeSearchesParts(request.matchMode)) return { queries: base, forms, parts: null };
    if (request.parts && request.parts.length === 0) return { queries: base, forms, parts: request.parts };
    // A failed split only loses the parts; the word itself is still searched.
    const words = await loadParts(base[0]).catch(() => [] as CompoundWord[]);
    const parts = partsFromList(words, request.parts);
    return { queries: normalizeOCRSearchQueries([...base, ...partQueries(words, parts)]), forms, parts: request.parts };
  }

  const baseQueries = useMemo(() => {
    const text = q.trim();
    if (!text) return [];
    if (!roman) return normalizeOCRSearchQueries(text);
    return formsFor === text ? composeQueries(chosenForms) : [];
  }, [q, roman, formsFor, chosenForms]);

  // The word the compound parts are read from: the query as typed, or for a
  // romanised query its first chosen Devanagari spelling.
  const compoundBase = baseQueries[0] ?? "";
  useEffect(() => {
    const text = compoundBase.trim();
    if (Array.from(text).length < 4 || isRomanQuery(text)) {
      setCompoundWords(null);
      setCompoundFor("");
      setChosenParts([]);
      return;
    }
    let active = true;
    const timer = window.setTimeout(async () => {
      try {
        const words = await loadParts(text);
        if (!active) return;
        const pending = pendingPartsRef.current;
        pendingPartsRef.current = null;
        setCompoundWords(words);
        setCompoundFor(text);
        setChosenParts(partsFromList(words, pending));
      } catch {
        if (active) setCompoundWords(null);
      }
    }, partsCacheRef.current.has(text) ? 0 : 260);
    return () => {
      active = false;
      window.clearTimeout(timer);
    };
  }, [compoundBase, loadParts]);

  const partsReady =
    modeSearchesParts(searchMode) && compoundWords !== null && compoundFor === compoundBase.trim() && compoundWords.length > 0;
  const currentQueries = useMemo(
    () =>
      partsReady && compoundWords
        ? normalizeOCRSearchQueries([...baseQueries, ...partQueries(compoundWords, chosenParts)])
        : baseQueries,
    [baseQueries, partsReady, compoundWords, chosenParts]
  );

  /** The parts as a request stores them: null while they are the default choice. */
  function requestParts(): string[] | null {
    if (!partsReady || !compoundWords) return null;
    return sameIds(chosenParts, defaultParts(compoundWords)) ? null : [...chosenParts];
  }

  function togglePart(term: string) {
    setChosenParts((prev) => (prev.includes(term) ? prev.filter((t) => t !== term) : [...prev, term]));
  }

  // ---------------------------------------------------------------- URL
  // The URL is the source of truth: on load and on back/forward the form is set
  // from it and the search it describes is run.
  const appliedUrlRef = useRef<string | null>(null);
  useEffect(() => {
    if (!router.isReady || loadingGranths) return;
    if (appliedUrlRef.current === router.asPath) return;
    appliedUrlRef.current = router.asPath;

    const parsed = parseSearchUrl(router.query);
    const { ids, missing } = resolveGranthValues(parsed.granthValues, granthOptions, granthAliases);
    const nextScope: SearchScope = parsed.granthValues.length ? "selected" : "all";
    setLinkWarning(
      missing.length
        ? `${plural(missing.length, "granth")} in this link could not be found (${missing.slice(0, 5).join(", ")}).`
        : null
    );
    pendingFormsRef.current = parsed.forms;
    pendingPartsRef.current = parsed.parts;
    setQ(parsed.q);
    setSearchMode(parsed.matchMode);
    setScriptOn({
      devanagari: !parsed.scripts || parsed.scripts.includes("devanagari"),
      gujarati: !parsed.scripts || parsed.scripts.includes("gujarati"),
    });
    setScope(nextScope);
    if (parsed.granthValues.length) setSelectedIds(ids);

    const request: SearchRequest = { ...parsed, scope: nextScope, granthIds: ids };
    // Old links (?customId=, ?langs=) are rewritten to the current form.
    const canonical = buildSearchUrl(request, keyById);
    if (granthOptions.length && canonical !== router.asPath && !isRomanQuery(parsed.q)) {
      appliedUrlRef.current = canonical;
      void router.replace(canonical, undefined, { shallow: true });
    }
    if (parsed.q && !(nextScope === "selected" && ids.length === 0)) void executeSearch(request);
    else {
      setResults([]);
      setSummary(null);
      setLastRequest(null);
      setPhase("idle");
    }
    // Runs when the URL changes or the granth list arrives; the form state it
    // writes is intentionally not a dependency.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [router.isReady, router.asPath, loadingGranths, granthOptions]);

  // "/" jumps to the search box, as in most search tools.
  useEffect(() => {
    function onKey(event: globalThis.KeyboardEvent) {
      const target = event.target as HTMLElement | null;
      if (event.key !== "/" || event.metaKey || event.ctrlKey) return;
      if (target && (target.tagName === "INPUT" || target.tagName === "TEXTAREA" || target.isContentEditable)) return;
      event.preventDefault();
      inputRef.current?.focus();
    }
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  // Escape closes the matched-pages sheet (the delivery dialog, when open, handles its own).
  useEffect(() => {
    if (!downloadPreview || deliveryFormat) return;
    function onKey(event: globalThis.KeyboardEvent) {
      if (event.key === "Escape") setDownloadPreview(null);
    }
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [downloadPreview, deliveryFormat]);

  // ---------------------------------------------------------------- search
  function formRequest(page: number): SearchRequest {
    return {
      q: q.trim(),
      forms: roman ? chosenForms.flat() : null,
      parts: requestParts(),
      scripts,
      matchMode: searchMode,
      scope,
      granthIds: scope === "all" ? [] : [...selectedIds],
      page,
    };
  }

  const formProblem = (() => {
    const text = q.trim();
    if (!text) return "Type a word to search.";
    if (Array.from(text).length < 2) return "Type at least 2 letters.";
    if (roman && formsFor !== text && !formsError) return null; // spellings still loading; run() waits for them
    if (scope === "selected" && selectedIds.length === 0) return "Choose at least one granth, or search all granths.";
    if (scope === "selected" && selectedIds.length > MAX_SELECTED_GRANTHS) {
      return `Choose at most ${MAX_SELECTED_GRANTHS} granths, or search all granths.`;
    }
    return null;
  })();

  // The six kosh granths, for "search in the koshes".
  const koshIds = useMemo(
    () => KOSHES.map((kosh) => optionByGranthKey.get(kosh.key)?.custom_id).filter((id): id is string => Boolean(id)),
    [optionByGranthKey]
  );

  /** Back to an empty first step: no word, no results, the page's own link. */
  function startAgain() {
    searchSeqRef.current += 1;
    setQ("");
    setResults([]);
    setSummary(null);
    setLastRequest(null);
    setError(null);
    setPhase("idle");
    setSettingsOpen(false);
    appliedUrlRef.current = "/";
    void router.push("/", undefined, { shallow: true, scroll: false });
    window.setTimeout(() => inputRef.current?.focus(), 0);
  }

  function forgetRecent(id: number) {
    setRecents((list) => list.filter((r) => r.id !== id));
    void fetch(`/api/search-history?id=${id}`, { method: "DELETE" });
  }

  function run(page: number, only?: { granthIds: string[] }) {
    if (only) {
      setScope("selected");
      setSelectedIds(only.granthIds);
    } else if (formProblem) {
      setError(formProblem);
      return;
    }
    setError(null);
    const request = only ? { ...formRequest(page), scope: "selected" as const, granthIds: only.granthIds } : formRequest(page);
    const url = buildSearchUrl(request, keyById);
    if (url !== router.asPath) {
      // Each new search adds a history entry, so Back returns to the previous one.
      appliedUrlRef.current = url;
      void router.push(url, undefined, { shallow: true, scroll: false });
    }
    void executeSearch(request);
  }

  function goToResultPage(page: number) {
    if (!lastRequest) return;
    const request = { ...lastRequest, page };
    const url = buildSearchUrl(request, keyById);
    if (url !== router.asPath) {
      appliedUrlRef.current = url;
      void router.replace(url, undefined, { shallow: true, scroll: false });
    }
    void executeSearch(request);
    document.getElementById("lt-results")?.scrollIntoView({ block: "start", behavior: "smooth" });
  }

  async function executeSearch(request: SearchRequest) {
    const seq = ++searchSeqRef.current;
    setError(null);
    try {
      if (isRomanQuery(request.q)) setPhase("spellings");
      const { queries, forms, parts } = await queriesFor(request);
      if (seq !== searchSeqRef.current) return;
      if (queries.length === 0) throw new Error("No spelling to search. Choose one of the spellings offered.");
      setPhase("searching");

      const params = new URLSearchParams();
      params.set("q", queries[0]);
      for (const variant of queries.slice(1)) params.append("queryVariant", variant);
      params.set("limit", String(RESULTS_PER_PAGE));
      params.set("page", String(request.page));
      params.set("matchMode", request.matchMode);
      if (request.scripts) params.set("scripts", request.scripts.join(","));
      if (request.scope === "selected") params.set("granths", request.granthIds.join(","));

      const res = await fetch(`/api/search?${params.toString()}`);
      const json = (await res.json()) as {
        results?: SearchResult[];
        total?: number;
        total_is_exact?: boolean;
        total_occurrences?: number;
        total_occurrences_exact?: boolean;
        occurrence_scanned_pages?: number;
        occurrence_scan_cap?: number;
        form_counts?: Array<{ form: string; count: number }>;
        page?: number;
        match_mode?: string;
        queries?: string[];
        missing_granths?: string[];
        error?: string;
      };
      if (seq !== searchSeqRef.current) return;
      if (!res.ok) throw new Error(json.error || `Search failed (${res.status})`);

      setResults(json.results ?? []);
      setExpandedPages(new Set());
      const exact = json.total_occurrences_exact !== false;
      setSummary({
        total: Number(json.total ?? 0),
        listTotal: Number(json.total ?? 0),
        counting: !exact,
        totalIsExact: json.total_is_exact !== false,
        occurrences: Number(json.total_occurrences ?? 0),
        occurrencesExact: json.total_occurrences_exact !== false,
        scannedPages: Number(json.occurrence_scanned_pages ?? 0),
        scanCap: Number(json.occurrence_scan_cap ?? 4000),
        formCounts: json.form_counts ?? [],
        page: Number(json.page ?? request.page),
        queries: json.queries?.length ? json.queries : queries,
        scripts: request.scripts,
        matchMode: parseOCRSearchModes(json.match_mode ?? request.matchMode),
        modeFellBack: Boolean(json.match_mode && json.match_mode !== request.matchMode),
        scopeLabel: request.scope === "all" ? "all granths" : plural(request.granthIds.length, "chosen granth"),
        granthIds: request.scope === "all" ? [] : request.granthIds,
        missingGranths: json.missing_granths ?? [],
      });
      setLastRequest({ ...request, forms, parts });
      setPhase("done");
      if (request.page === 1) {
        const label = [
          plainModeLabel(request.matchMode),
          request.scope === "all" ? "all granths" : plural(request.granthIds.length, "chosen granth"),
        ].join(" · ");
        void fetch("/api/search-history", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ query: request.q, url: buildSearchUrl({ ...request, page: 1 }, keyById), label }),
        }).then(loadRecents, () => undefined);
      }
      // More hit pages than /api/search checks at once: count them all in the
      // background and replace the "+" totals when that is done.
      if (!exact) {
        const countParams = new URLSearchParams(params);
        // The server may have searched a short word as all its forms instead of anywhere inside a word.
        if (json.match_mode) countParams.set("matchMode", json.match_mode);
        countParams.delete("limit");
        countParams.delete("page");
        const countAll = async () => {
          try {
            const res = await fetch(`/api/search-count?${countParams.toString()}`);
            const count = (await res.json()) as { pages?: number; occurrences?: number; formCounts?: Array<{ form: string; count: number }>; error?: string };
            if (seq !== searchSeqRef.current) return;
            if (res.status === 422) {
              setSummary((prev) => (prev ? { ...prev, counting: false, tooBroad: true } : prev));
              return;
            }
            if (!res.ok) throw new Error(count.error || "count failed");
            setSummary((prev) =>
              prev
                ? {
                    ...prev,
                    counting: false,
                    total: Number(count.pages ?? prev.total),
                    totalIsExact: true,
                    occurrences: Number(count.occurrences ?? prev.occurrences),
                    occurrencesExact: true,
                    formCounts: count.formCounts ?? prev.formCounts,
                  }
                : prev
            );
          } catch {
            if (seq === searchSeqRef.current) setSummary((prev) => (prev ? { ...prev, counting: false } : prev));
          }
        };
        countRetryRef.current = countAll;
        void countAll();
      }
    } catch (e) {
      if (seq !== searchSeqRef.current) return;
      setError(readableError(e));
      setPhase(summary ? "done" : "idle");
    }
  }

  // True once the form no longer describes the results on screen.
  const resultsStale = Boolean(
    lastRequest &&
      phase === "done" &&
      (lastRequest.q !== q.trim() ||
        lastRequest.matchMode !== searchMode ||
        String(lastRequest.scripts) !== String(scripts) ||
        (roman && formsFor === q.trim() && !sameIds(lastRequest.forms ?? [], chosenForms.flat())) ||
        (partsReady && String(lastRequest.parts) !== String(requestParts())) ||
        lastRequest.scope !== scope ||
        (scope === "selected" && !sameIds(lastRequest.granthIds, selectedIds)))
  );

  // A changed option (find mode, script, books, a spelling chip) searches again
  // by itself; only a changed word waits for the reader to press Search
  // (Sahebji's screen showed "Settings changed. Search again" to be tapped).
  const phaseRef = useRef(phase);
  useEffect(() => {
    phaseRef.current = phase;
  });
  const optionsKey = JSON.stringify([searchMode, scripts, scope, selectedIds, chosenForms]);
  const lastOptionsKey = useRef(optionsKey);
  useEffect(() => {
    if (lastOptionsKey.current === optionsKey) return;
    lastOptionsKey.current = optionsKey;
    if (!resultsStale || !lastRequest || lastRequest.q !== q.trim()) return;
    // A search started meanwhile (the kosh button, Back to another search)
    // already answers the new options: then nothing more is sent.
    const seq = searchSeqRef.current;
    const timer = window.setTimeout(() => {
      if (searchSeqRef.current === seq && phaseRef.current === "done") void run(1);
    }, 450);
    return () => window.clearTimeout(timer);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [optionsKey]);

  function onSearchKeyDown(event: KeyboardEvent<HTMLInputElement>) {
    // Not while a Hindi/Gujarati keyboard is still composing a letter (Enter picks the letter there).
    if (event.key === "Enter" && !loading && !event.nativeEvent.isComposing) run(1);
  }

  function toggleGranth(id: string) {
    setError(null);
    setSelectedIds((prev) => (prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]));
  }

  function setScriptEnabled(script: OCRSearchScript, on: boolean) {
    // At least one script always counts.
    setScriptOn((prev) => {
      const next = { ...prev, [script]: on };
      return next.devanagari || next.gujarati ? next : prev;
    });
  }

  // ---------------------------------------------------------------- preview / export
  function granthTitle(result: SearchResult) {
    const option = result.granth_key ? optionByGranthKey.get(result.granth_key) : undefined;
    return option?.display_name ?? result.pdf_name;
  }

  /**
   * The download sheet for a result's granth. With `onlyPage`, just that page
   * is chosen (13 Nov 2026: "I found it in the search; now I want this page —
   * do I have to go to the Library?"), with no nearby pages.
   */
  async function openDownloadPreview(result: SearchResult, onlyPage?: number) {
    if (!summary) return;
    const queries = result.matched_queries?.length ? result.matched_queries : summary.queries;
    const cacheKey = [result.custom_id, result.source_rel_path, queries.join("|"), summary.matchMode, summary.scripts ?? ""].join("\n");
    setDownloadPreview({
      result,
      title: granthTitle(result),
      bookNo: bookNo(result.granth_key ? optionByGranthKey.get(result.granth_key)?.key : undefined),
      query: queries[0],
      queries,
      matchMode: summary.matchMode,
      scripts: summary.scripts,
      loading: true,
      downloading: false,
      error: null,
      notice: null,
      preview: null,
      selectedPages: [],
      contextPages: onlyPage ? 0 : DEFAULT_CONTEXT_PAGE_RADIUS,
      granthPagesInput: "",
      granthPagesNote: onlyPage ? `Only page ${result.printed_page ?? onlyPage} is chosen. Press “Full PDF” below to download it.` : null,
    });
    try {
      let preview = previewCacheRef.current.get(cacheKey);
      if (!preview) {
        const params = new URLSearchParams();
        params.set("customId", result.custom_id);
        params.set("q", queries[0]);
        for (const variant of queries.slice(1)) params.append("queryVariant", variant);
        params.set("matchMode", summary.matchMode);
        if (summary.scripts) params.set("scripts", summary.scripts.join(","));
        if (result.source_rel_path) params.set("sourceRelPath", result.source_rel_path);
        const res = await fetch(`/api/search-match-pages?${params.toString()}`);
        const json = (await res.json()) as SearchMatchPreview & { error?: string };
        if (!res.ok) throw new Error(json.error || `Could not load the matched pages (${res.status})`);
        preview = json;
        previewCacheRef.current.set(cacheKey, preview);
      }
      const loaded = preview;
      setDownloadPreview((prev) =>
        prev && prev.result === result
          ? {
              ...prev,
              loading: false,
              preview: loaded,
              queries: loaded.queries?.length ? loaded.queries : prev.queries,
              selectedPages: onlyPage ? [onlyPage] : loaded.pages.map((page) => page.page_number),
            }
          : prev
      );
    } catch (e) {
      setDownloadPreview((prev) =>
        prev && prev.result === result ? { ...prev, loading: false, error: e instanceof Error ? e.message : String(e) } : prev
      );
    }
  }

  function setPreviewPages(update: (pages: Set<number>, preview: SearchMatchPreview) => void) {
    setDownloadPreview((prev) => {
      if (!prev?.preview) return prev;
      const pages = new Set(prev.selectedPages);
      update(pages, prev.preview);
      return { ...prev, selectedPages: [...pages].sort((a, b) => a - b) };
    });
  }

  /** Chooses exactly the matching pages printed with the typed granth page numbers. */
  function chooseGranthPages() {
    setDownloadPreview((prev) => {
      if (!prev?.preview) return prev;
      const wanted = parseGranthPageInput(prev.granthPagesInput);
      if (wanted.length === 0) return { ...prev, granthPagesNote: "Type granth page numbers, e.g. 86 88 301-303." };
      const bookPages = (prev.preview.printed_pages ?? []).map(([page_number, printed_page]) => ({ page_number, printed_page }));
      const { pdfPages, missing } = pdfPagesForGranthPages(
        bookPages.length ? bookPages : prev.preview.pages,
        wanted,
        prev.preview.page_count ?? 0
      );
      const matched = new Set(prev.preview.pages.map((page) => page.page_number));
      const withoutWord = pdfPages.filter((page) => !matched.has(page)).length;
      // in plain words (Diksha, 17 Nov 2026: "Chose 3 pages, 3 without the word — what is this?")
      const found = pdfPages.length
        ? `Page${pdfPages.length === 1 ? "" : "s"} ${wanted.filter((w) => !missing.includes(w)).join(", ")} ticked below.` +
          (withoutWord === pdfPages.length
            ? ` The searched word is not on ${pdfPages.length === 1 ? "this page" : "these pages"}, but ${pdfPages.length === 1 ? "it" : "they"} will be downloaded as asked.`
            : withoutWord
              ? ` ${withoutWord} of them do not have the searched word, but all will be downloaded as asked.`
              : "")
        : "";
      const notFound = missing.length ? ` This book has no page ${missing.join(", ")}.` : "";
      // what to do next (13 Nov 2026: "I typed the page number but did not know what to do next")
      const next = pdfPages.length ? " Now press “Full PDF” at the bottom." : "";
      return { ...prev, selectedPages: pdfPages, granthPagesNote: found + notFound + next };
    });
  }

  async function downloadMatchedPages(format: ExportFormat, delivery: DeliveryMode, fileName: string, email?: string) {
    if (!downloadPreview?.preview || downloadPreview.selectedPages.length === 0) return;
    const preview = downloadPreview.preview;
    setDownloadPreview((prev) => (prev ? { ...prev, downloading: true, error: null, notice: null } : prev));
    try {
      const res = await fetch(EXPORT_ENDPOINTS[format], {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          customId: preview.custom_id,
          sourceRelPath: downloadPreview.result.source_rel_path || "",
          granthName: downloadPreview.title,
          q: downloadPreview.query,
          queryVariants: downloadPreview.queries.slice(1),
          matchMode: downloadPreview.matchMode,
          scripts: downloadPreview.scripts,
          pages: downloadPreview.selectedPages,
          ...(format === "pdf" ? { contextPages: downloadPreview.contextPages } : {}),
          ...(usesCsvColumns(format) ? { columns: csvColumns } : {}),
          delivery,
          email,
          fileName,
          title: downloadPreview.title,
        }),
      });
      if (!res.ok) {
        const json = (await res.json().catch(() => ({}))) as { error?: string };
        throw new Error(json.error || `${EXPORT_INFO[format].label} export failed (${res.status})`);
      }
      if (delivery === "email") {
        const json = (await res.json()) as { email?: string; row_count?: number };
        setDeliveryFormat(null);
        setDownloadPreview((prev) =>
          prev
            ? {
                ...prev,
                downloading: false,
                notice: `Sent to ${json.email || email}${typeof json.row_count === "number" ? ` with ${plural(json.row_count, EXPORT_INFO[format].unit)}` : ""}.`,
              }
            : prev
        );
        return;
      }
      const blob = await res.blob();
      const fallbackName = `${fileSafe(downloadPreview.title)}_${fileSafe(downloadPreview.queries.join("_"))}${EXPORT_INFO[format].ext}`;
      downloadBlob(blob, fileName || filenameFromResponse(res, fallbackName), "search");
      setDeliveryFormat(null);
      setDownloadPreview(null);
    } catch (e) {
      setDownloadPreview((prev) => (prev ? { ...prev, downloading: false, error: e instanceof Error ? e.message : String(e) } : prev));
    }
  }

  // ---------------------------------------------------------------- render helpers
  const totalPages = summary ? Math.max(1, Math.ceil(summary.listTotal / RESULTS_PER_PAGE)) : 1;

  function textViewerHref(result: SearchResult) {
    if (!summary || !result.granth_key) return "";
    const params = new URLSearchParams();
    params.set("granthKey", result.granth_key);
    params.set("page", String(result.source_page_number ?? result.page_number));
    const queries = result.matched_queries?.length ? result.matched_queries : summary.queries;
    params.set("q", queries[0] ?? "");
    for (const variant of queries.slice(1)) params.append("queryVariant", variant);
    params.set("matchMode", summary.matchMode);
    if (summary.scripts) params.set("scripts", summary.scripts.join(","));
    return `/ocr-text-viewer?${params.toString()}`;
  }

  function renderResult(result: SearchResult, index: number) {
    if (!summary) return null;
    const queries = result.matched_queries?.length ? result.matched_queries : summary.queries;
    const occurrences = result.occurrences ?? [];
    const cardKey = `${result.granth_key ?? result.custom_id}:${result.page_number}`;
    const expanded = expandedPages.has(cardKey);
    const shown = expanded ? occurrences : occurrences.slice(0, 1);
    const hidden = occurrences.length - shown.length;
    const option = result.granth_key ? optionByGranthKey.get(result.granth_key) : undefined;
    const canOpenPdf = isValidHttpUrl(result.pdf_url);
    const verified = result.verified !== false;

    return (
      <article key={`${cardKey}:${index}`} className={`ltCard${verified ? "" : " isUnverified"}`}>
        <header className="ltCardHead">
          <div>
            <h3>{granthTitle(result)}</h3>
            {option?.native_title && !granthTitle(result).startsWith(option.native_title) ? <p className="ltCardNative">{option.native_title}</p> : null}
            {/* Different editions can share a name; the number (or volume) tells them apart. */}
            {bookNo(option?.key) || option?.series ? (
              <p className="ltCardMeta">{bookNo(option?.key) ? `No. ${bookNo(option?.key)}` : option?.series}</p>
            ) : null}
          </div>
          <div className="ltFolio" title={result.printed_page ? `PDF page ${result.page_number}` : "PDF page"}>
            <span>page</span>
            <strong>{result.printed_page ?? result.page_number}</strong>
            {result.printed_page ? <small>PDF {result.page_number}</small> : null}
          </div>
        </header>
        {!verified ? <p className="ltCardNote">Not confirmed on this page</p> : null}
        {occurrences[0] ? <Loupe occurrence={occurrences[0]} /> : null}

        <div className="ltCardText">
          {shown.length ? (
            shown.map((occurrence, i) => (
              <p key={i} className="indic">
                <Ringed text={occurrence.snippet} start={occurrence.matchStart} end={occurrence.matchEnd} />
              </p>
            ))
          ) : (
            <p className="indic">{ringAll(result.snippet, queries, summary.matchMode, summary.scripts)}</p>
          )}
        </div>

        <footer className="ltCardFoot">
          {canOpenPdf ? (
            <button
              type="button"
              className="ltPrimary"
              onClick={() =>
                setPdfTarget({
                  pdfUrl: result.pdf_url,
                  page: result.page_number,
                  title: granthTitle(result),
                  searchTerm: queries[0],
                  searchTerms: queries,
                  searchMode: summary.matchMode,
                  searchScripts: summary.scripts,
                })
              }
            >
              Read this page
            </button>
          ) : result.granth_key ? (
            <Link className="ltPrimary" href={textViewerHref(result)}>
              Read this page
            </Link>
          ) : null}
          {occurrences.length > 1 ? (
            <button
              type="button"
              className="ltLink"
              onClick={() =>
                setExpandedPages((prev) => {
                  const next = new Set(prev);
                  if (next.has(cardKey)) next.delete(cardKey);
                  else next.add(cardKey);
                  return next;
                })
              }
            >
              {expanded ? "Show less" : `${hidden} more on this page`}
            </button>
          ) : null}
          {canOpenPdf ? (
            // Diksha, 24 Nov 2026: "Download this page aur Download pages me farak kya hai" — each says what it gives
            <button type="button" className="ltLink" onClick={() => void openDownloadPreview(result, result.page_number)} title="A PDF of this one page, the word ringed">
              Download this page (PDF)
            </button>
          ) : null}
          {canOpenPdf ? (
            <button type="button" className="ltLink" onClick={() => void openDownloadPreview(result)} title="Choose several pages of this book: every page with the word, or pages by number">
              Download more pages of this book
            </button>
          ) : (
            // Diksha, 16 Nov 2026: "one card has only Read this page, another three options — why?"
            <span className="ltCardNote">Only the text of this book is in the library (no scanned PDF yet), so &ldquo;Read this page&rdquo; works but its pages cannot be downloaded.</span>
          )}
        </footer>
      </article>
    );
  }

  const pageLabel = summary ? `Page ${summary.page} of ${nf.format(totalPages)}` : "";

  // ---------------------------------------------------------------- page
  return (
    <main className="lt">
      <Head>
        <title>Search</title>
      </Head>
      <div className="ltFrame">
        <header className="ltTop">
          <h1>Search the granths</h1>
          <AppNav current="search" />
        </header>

        <section className="ltSearch" aria-label="Search">
          {!summary && !loading ? (
            <h2 className="ltStepQ">
              <label htmlFor="search-query">What do you want to find?</label>
            </h2>
          ) : null}
          <div className="ltBox">
            <input
              ref={inputRef}
              id="search-query"
              className="indic"
              value={q}
              onChange={(e) => setQ(e.target.value)}
              onKeyDown={onSearchKeyDown}
              placeholder="Type a word: हिंसा, હિંસા or hinsa"
              aria-label="Word to search"
              autoComplete="off"
              autoCorrect="off"
              autoCapitalize="off"
              enterKeyHint="search"
              spellCheck={false}
            />
            <button type="button" className="ltGo" onClick={() => run(1)} disabled={loading} aria-busy={loading}>
              {loading ? "Searching…" : "Search"}
            </button>
          </div>
          <div className="ltPhoto">
            <PhotoTextButton
              label="Word from a photo"
              disabled={loading}
              onText={(text) => {
                const words = photoWords(text);
                if (words.length === 1) {
                  setQ(words[0]);
                  setPhotoPicks([]);
                } else setPhotoPicks(words.slice(0, 80));
              }}
            />
          </div>
          {photoPicks.length ? (
            <div className="ltPhotoPicks" aria-label="Words in the photo">
              <p className="ltMuted">Tap the word to search:</p>
              <div className="ltPhotoChips">
                {photoPicks.map((word) => (
                  <button
                    key={word}
                    type="button"
                    className="ltSpelling indic"
                    onClick={() => {
                      setQ(word);
                      setPhotoPicks([]);
                      inputRef.current?.focus();
                    }}
                  >
                    {word}
                  </button>
                ))}
              </div>
              <button type="button" className="exGhost" onClick={() => setPhotoPicks([])}>
                Close
              </button>
            </div>
          ) : null}

          {roman ? (
            <div className="ltSpellings" aria-live="polite">
              {formsError ? (
                <span className="ltWarn">{formsError}</span>
              ) : formsFor !== q.trim() || !formsWords ? (
                <span className="ltMuted">…</span>
              ) : (
                <>

                  {formsWords.map((word, wordIndex) =>
                    word.forms.slice(0, 4).map((form) => {
                      const on = chosenForms[wordIndex]?.includes(form.form) ?? false;
                      return (
                        <button
                          key={`${wordIndex}-${form.form}`}
                          type="button"
                          className={`ltSpelling${on ? " isOn" : ""}`}
                          aria-pressed={on}
                          onClick={() => toggleForm(wordIndex, form.form)}
                          title={on ? "Click to stop searching this spelling" : "Click to also search this spelling"}
                        >
                          {on ? <LightTableIcon name="check" size={14} /> : null}
                          <span className="indic">{form.form}</span>
                        </button>
                      );
                    })
                  )}
                </>
              )}
            </div>
          ) : null}

          {partsReady && compoundWords ? (
            <div className="ltParts" aria-live="polite">
              {compoundWords.map((word) => (
                <div key={word.word} className="ltPartsRow">
                  <span className="ltPartsLabel">
                    <span className="indic">{word.word}</span>{" "}
                    {word.inKosh.length ? "is in the koshes; its parts:" : "is made of:"}
                  </span>
                  {word.parts.map((part, index) => {
                    const key = `${word.word}-${index}-${part.text}`;
                    if (part.kind === "prefix" || part.kind === "ending") {
                      return (
                        <span
                          key={key}
                          className="ltPartFixed indic"
                          title={part.kind === "prefix" ? "A prefix (not searched on its own)" : "A case ending (not searched)"}
                        >
                          {part.kind === "prefix" ? `${part.term}-` : `-${part.text}`}
                        </span>
                      );
                    }
                    const term = part.term ?? part.text;
                    const on = chosenParts.includes(term);
                    const where =
                      part.kind === "unknown"
                        ? "Not in the koshes"
                        : part.agamicOnly
                          ? "Only in the Agamic Vyutpatti Kosh"
                          : `In ${part.koshes?.join(", ") || "the kosh text"}`;
                    const also = part.alias ? ` Also searched as ${part.alias}.` : "";
                    const pages = typeof part.pages === "number" ? ` ${plural(part.pages, "page")} in the library.` : "";
                    return (
                      <button
                        key={key}
                        type="button"
                        className={`ltSpelling ltPart${on ? " isOn" : ""}${part.kind === "word" && !part.agamicOnly ? "" : " isOutsideKosh"}`}
                        aria-pressed={on}
                        onClick={() => togglePart(term)}
                        title={`${where}.${also}${pages} Click to ${on ? "stop searching" : "also search"} this part.`}
                      >
                        {on ? <LightTableIcon name="check" size={14} /> : null}
                        <span className="indic">{term}</span>
                      </button>
                    );
                  })}
                </div>
              ))}
              {koshIds.length && chosenParts.length ? (
                <button
                  type="button"
                  className="ltLink ltPartsKosh"
                  onClick={() => run(1, { granthIds: koshIds })}
                  disabled={loading}
                  title="Search the word and the chosen parts in Abhidhan Vyutpatti Prakriya Kosh, Shabda Ratna Mahodadhi and Apte"
                >
                  Search these in the koshes
                </button>
              ) : null}
            </div>
          ) : null}

          {settingsOpen ? (
            <div id="lt-options" className="ltOptions ltWhereStep" role="group" aria-labelledby="lt-where">
              <div className="ltWhereHead">
                <h2 id="lt-where" className="ltStepQ">Where and how?</h2>
                <button type="button" className="ltPrimary" onClick={() => setSettingsOpen(false)}>
                  Done
                </button>
              </div>
              <div className="ltOption">
                <span className="ltOptionLabel">Find</span>
                <div className="ltChoices" role="group" aria-label="Find" aria-describedby="lt-mode-hint">
                  {OCR_SEARCH_MODE_OPTIONS.map((option) => {
                    const on = searchModeList(searchMode).includes(option.mode);
                    return (
                      <label key={option.mode} className={on ? "isOn" : ""}>
                        <input type="checkbox" checked={on} onChange={() => toggleSearchMode(option.mode)} />
                        {PLAIN_MODE_LABELS[option.mode]}
                      </label>
                    );
                  })}
                </div>
                <p id="lt-mode-hint" className="ltMuted ltModeHint">
                  {searchModeList(searchMode).length > 1
                    ? "Both ticked: you get every page either one finds."
                    : "Tick a second one to see the pages either one finds."}
                </p>
              </div>

              <div className="ltOption">
                <span className="ltOptionLabel">Script</span>
                <div className="ltChoices">
                  {(Object.keys(SCRIPT_LABELS) as OCRSearchScript[]).map((script) => (
                    <label key={script} className={scriptOn[script] ? "isOn" : ""}>
                      <input type="checkbox" checked={scriptOn[script]} onChange={() => setScriptEnabled(script, !scriptOn[script])} />
                      {script === "devanagari" ? "Sanskrit / Devanagari" : "Gujarati"}
                    </label>
                  ))}
                </div>
              </div>

              <div className="ltOption">
                <span className="ltOptionLabel">Books</span>
                <div className="ltChoices" role="radiogroup" aria-label="Search in">
                  <label className={scope === "all" ? "isOn" : ""}>
                    <input
                      type="radio"
                      name="lt-scope"
                      checked={scope === "all"}
                      onChange={() => {
                        setScope("all");
                        setPickerOpen(false);
                      }}
                    />
                    All books
                  </label>
                  <label className={scope === "selected" ? "isOn" : ""}>
                    <input
                      type="radio"
                      name="lt-scope"
                      checked={scope === "selected"}
                      onChange={() => {
                        setScope("selected");
                        setPickerOpen(true);
                      }}
                    />
                    Choose books{selectedIds.length ? ` (${selectedIds.length})` : ""}
                  </label>
                </div>
              </div>
            </div>
          ) : (
            <p className="ltMuted ltOptionsNow">
              {[
                plainModeLabel(searchMode),
                scripts ? `only ${scripts.map((s) => SCRIPT_LABELS[s]).join(" + ")}` : "Devanagari + Gujarati",
                scope === "selected" ? `in ${plural(selectedIds.length, "chosen book")}` : "in all books",
              ]
                .filter(Boolean)
                .join(" · ")}{" "}
              <button type="button" className="ltLink" aria-controls="lt-options" aria-expanded={false} onClick={() => setSettingsOpen(true)}>
                Change
              </button>
            </p>
          )}

          {scope === "selected" && selectedIds.length > 0 ? (
            <div className="ltChosen" aria-label="Chosen books">
              {selectedIds.map((id) => {
                const row = optionById.get(id);
                return (
                  <span key={id} className="ltChip">
                    <span title={row?.display_name ?? id}>{row?.display_name ?? id}</span>
                    <button type="button" onClick={() => toggleGranth(id)} aria-label={`Remove ${row?.display_name ?? id}`}>
                      <LightTableIcon name="close" size={14} />
                    </button>
                  </span>
                );
              })}
              {!pickerOpen ? (
                <button type="button" className="ltLink" onClick={() => setPickerOpen(true)}>
                  Edit
                </button>
              ) : null}
            </div>
          ) : null}
          {linkWarning ? <p className="ltWarn" role="status">{linkWarning}</p> : null}

          {scope === "selected" && pickerOpen ? (
            <div className="ltPicker">
              <div className="ltPickerBar">
                <input
                  value={nameFilter}
                  onChange={(e) => setNameFilter(e.target.value)}
                  placeholder="Book name or number"
                  aria-label="Find a book"
                  className="indic"
                />
                <button type="button" className="ltPrimary" onClick={() => setPickerOpen(false)}>
                  Done
                </button>
              </div>
              <div className="ltPickerList" aria-label="Books">
                {loadingGranths ? (
                  <p className="ltMuted" role="status">Loading books…</p>
                ) : granthLoadError ? (
                  <p className="ltError" role="alert">Could not load the list of books: {granthLoadError}</p>
                ) : filteredOptions.length === 0 ? (
                  <p className="ltMuted">No book matches “{nameFilter}”.</p>
                ) : (
                  filteredOptions.slice(0, PICKER_LIMIT).map((row) => {
                    const checked = selectedIds.includes(row.custom_id);
                    return (
                      <label key={row.custom_id} className={`ltPickRow${checked ? " isOn" : ""}`}>
                        <input type="checkbox" checked={checked} onChange={() => toggleGranth(row.custom_id)} />
                        <span className="ltPickName">
                          <strong>{row.display_name}</strong>
                          {row.native_title && row.title ? <span className="indic">{row.native_title}</span> : null}
                        </span>
                        {bookNo(row.key) ? <span className="ltPickNo">No. {bookNo(row.key)}</span> : null}
                      </label>
                    );
                  })
                )}
                {filteredOptions.length > PICKER_LIMIT ? (
                  <p className="ltMuted">Type more of the name to see the rest.</p>
                ) : null}
              </div>
            </div>
          ) : null}

          {error ? (
            <p className="ltError" role="alert">
              {error}
              {error === DB_UNAVAILABLE ? (
                <>
                  {" "}
                  <button type="button" className="ltLink" onClick={() => run(lastRequest?.page ?? 1)}>
                    Search again
                  </button>
                </>
              ) : null}
            </p>
          ) : null}

          {!summary && !loading && recents.length ? (
            <div className="ltRecents">
              <h2>Recent searches</h2>
              <ul>
                {recents.map((r) => (
                  <li key={r.id}>
                    <Link href={r.url} className="ltRecent" scroll={false}>
                      <span className="ltRecentQ indic">{r.query}</span>
                      {r.label ? <span className="ltRecentHow">{r.label}</span> : null}
                    </Link>
                    <button type="button" className="ltRecentForget" aria-label={`Remove ${r.query}`} onClick={() => forgetRecent(r.id)}>
                      <LightTableIcon name="close" size={14} />
                    </button>
                  </li>
                ))}
              </ul>
            </div>
          ) : null}
        </section>

        {summary && lastRequest ? (
          <ol className="exTrail ltTrail" aria-label="This search">
            <li>
              <button type="button" className="indic" onClick={() => { window.scrollTo({ top: 0, behavior: "smooth" }); inputRef.current?.focus(); }}>
                {lastRequest.q}
              </button>
            </li>
            <li>
              <button type="button" onClick={() => { setSettingsOpen(true); window.scrollTo({ top: 0, behavior: "smooth" }); }}>
                {summary.scopeLabel} · {plainModeLabel(summary.matchMode)}
              </button>
            </li>
            <li className="exTrailEnd">
              <button type="button" className="exGhost" onClick={startAgain}>
                Start again
              </button>
            </li>
          </ol>
        ) : null}

        <section id="lt-results" className={`ltResults${summary || loading ? " ltGlass" : ""}${phase === "done" ? " isLit" : ""}`} aria-busy={loading} aria-live="polite">
          {loading ? (
            <p className="ltLoading" role="status">
              <span className="ltSpinner" aria-hidden="true" /> Searching…
            </p>
          ) : null}

          {summary && !loading ? (
            <div className="ltSummary">
              {summary.total > 0 ? (
                <div className="ltTally">
                  <p>
                    <strong>
                      {/* Until the exact count arrives, the times seen so far are only the first pages'. */}
                      {summary.occurrencesExact
                        ? nf.format(summary.occurrences)
                        : summary.counting
                          ? "…"
                          : summary.tooBroad
                            ? "Many"
                            : `${nf.format(summary.occurrences)}+`}
                    </strong>
                    <span>times</span>
                  </p>
                  <p className="isSecond">
                    <strong>
                      {/* Not yet exact, the total is the index's, which can only be higher. */}
                      {summary.totalIsExact ? "" : "~"}
                      {nf.format(summary.total)}
                    </strong>
                    <span>pages</span>
                  </p>
                  <p className="ltTallyWord indic">{summary.queries.join(", ")}</p>
                </div>
              ) : null}
              {!summary.occurrencesExact && summary.total > 0 ? (
                <p className="ltWarn">
                  {summary.counting ? (
                    <>
                      <span className="ltSpinner" aria-hidden="true" /> Counting every page…
                    </>
                  ) : summary.tooBroad ? (
                    <>This word is on too many pages to count every one; the page total is an estimate.</>
                  ) : (
                    <>
                      Counted in the first {nf.format(summary.scannedPages)} pages.{" "}
                      <button
                        type="button"
                        className="ltLink"
                        onClick={() => {
                          setSummary((prev) => (prev ? { ...prev, counting: true } : prev));
                          void countRetryRef.current?.();
                        }}
                      >
                        Count all pages
                      </button>
                    </>
                  )}
                </p>
              ) : null}
              {summary.modeFellBack ? (
                <p className="ltWarn">“Anywhere inside a word” needs at least 3 letters, so this short word was searched as the word and all its forms instead.</p>
              ) : null}
              {summary.missingGranths.length ? (
                <p className="ltWarn">{plural(summary.missingGranths.length, "chosen book")} could not be found and were left out.</p>
              ) : null}
              {resultsStale ? (
                <p className="ltStale" role="status">
                  Settings changed.{" "}
                  <button type="button" className="ltLink" onClick={() => run(1)}>
                    Search again
                  </button>
                </p>
              ) : null}
              {summary.formCounts.length > 1 ? (
                <details className="ltForms">
                  <summary>Forms found</summary>
                  <ul>
                    {summary.formCounts.map((entry) => (
                      <li key={entry.form}>
                        <span className="indic">{entry.form}</span> <b>{nf.format(entry.count)}</b>
                      </li>
                    ))}
                  </ul>
                </details>
              ) : null}
              {results.length > 0 ? (
                <button type="button" className="ltLink ltExportAll" onClick={() => setExportDialogOpen(true)}>
                  <LightTableIcon name="export" size={16} />
                  Download all results
                </button>
              ) : null}
            </div>
          ) : null}

          {summary && results.length === 0 && !loading ? (
            <div className="ltEmpty">
              <p>
                Nothing found for <span className="indic">{summary.queries.join(", ")}</span>.
              </p>
            </div>
          ) : null}

          {results.length > 0 && summary && !loading ? <div className="ltCards">{results.map(renderResult)}</div> : null}

          {results.length > 0 && summary && totalPages > 1 && !loading ? (
            <nav className="ltPager" aria-label="Result pages">
              <button type="button" onClick={() => goToResultPage(summary.page - 1)} disabled={summary.page <= 1}>
                ← Previous
              </button>
              <span>{pageLabel}</span>
              <button type="button" onClick={() => goToResultPage(summary.page + 1)} disabled={summary.page >= totalPages}>
                Next →
              </button>
            </nav>
          ) : null}
        </section>
      </div>

      {downloadPreview
        ? (() => {
            const selectedSet = new Set(downloadPreview.selectedPages);
            const selectedCount = downloadPreview.selectedPages.length;
            const maxPages = downloadPreview.preview?.max_download_pages ?? 0;
            const expanded = expandPagesWithContext(downloadPreview.selectedPages, downloadPreview.contextPages);
            const finalPageCount = selectedCount > 0 ? expanded.length : 0;
            const tooManyPages = Boolean(maxPages && finalPageCount > maxPages);
            // The matching pages, and any other page the reader chose by its number.
            const pageRows: SearchMatchPage[] = (() => {
              const preview = downloadPreview.preview;
              if (!preview) return [];
              const matched = new Set(preview.pages.map((page) => page.page_number));
              const printed = new Map(preview.printed_pages ?? []);
              const extra = downloadPreview.selectedPages
                .filter((page) => !matched.has(page))
                .map((page) => ({ page_number: page, printed_page: printed.get(page) ?? null, occurrence_count: 0, snippet: "" }));
              return [...preview.pages, ...extra].sort((a, b) => a.page_number - b.page_number);
            })();
            const close = () => {
              setDeliveryFormat(null);
              setDownloadPreview(null);
            };
            const busy = downloadPreview.downloading;
            const blocked = selectedCount === 0 ? "Choose at least one page." : null;
            const choice = (format: ExportFormat) => ({
              onSelect: () => setDeliveryFormat(format),
              busy: busy && deliveryFormat === format,
              disabled: busy || blocked !== null || (format === "pdf" && tooManyPages),
            });
            return (
              <Sheet
                open
                title="Download pages"
                subtitle={downloadPreview.title}
                onClose={close}
                busy={busy}
                footer={
                  downloadPreview.preview ? (
                    <ExportActions
                      hint={blocked ?? (tooManyPages ? `Full PDF: choose ${maxPages} PDF pages or fewer.` : null)}
                      secondary={{ id: "linelist", label: "Line list", detail: "A PDF of every matching line with two lines above and below, and its line and page number", busyLabel: "Building", ...choice("linelist") }}
                      primary={{ id: "pdf", label: "Full PDF", detail: "The chosen pages as one PDF, the word ringed", busyLabel: "Building", ...choice("pdf") }}
                      more={[
                        { id: "wordlist", label: "Word list (PDF)", detail: MORE_EXPORT_DETAILS.wordlist, busyLabel: "Building word list", ...choice("wordlist") },
                        { id: "numbers", label: "Page & line numbers (PDF)", detail: MORE_EXPORT_DETAILS.numbers, busyLabel: "Building list", ...choice("numbers") },
                        { id: "csv", label: "Spreadsheet (CSV)", detail: MORE_EXPORT_DETAILS.csv, busyLabel: "Building CSV", ...choice("csv") },
                        { id: "sheetpdf", label: "Spreadsheet as PDF", detail: MORE_EXPORT_DETAILS.sheetpdf, busyLabel: "Building the table", ...choice("sheetpdf") },
                      ]}
                    />
                  ) : null
                }
              >
                {downloadPreview.loading ? (
                  <div className="sheetLoading" role="status">
                    <span className="sheetSpinner" aria-hidden="true" /> Finding every matching page in this book…
                  </div>
                ) : null}
                {downloadPreview.error ? <p className="sheetNote is-error" role="alert">{downloadPreview.error}</p> : null}
                {downloadPreview.notice ? <p className="sheetNote is-ok" role="status">{downloadPreview.notice}</p> : null}

                {downloadPreview.preview ? (
                  <>
                    <div className="sheetStats">
                      <div className="sheetStat">
                        <strong>{selectedCount}<small style={{ fontSize: 13, fontWeight: 500 }}> / {downloadPreview.preview.total_matched_pages}</small></strong>
                        <span>pages chosen</span>
                      </div>
                      <div className="sheetStat">
                        <strong>{finalPageCount}</strong>
                        <span>pages in the PDF</span>
                      </div>
                    </div>
                    {downloadPreview.preview.truncated ? (
                      <p className="sheetSmall">The list is capped. Narrow the search to see every page.</p>
                    ) : null}

                    <details className="sheetFold">
                      <summary>
                        <LightTableIcon name="chevron" size={14} /> PDF options
                        <em>{downloadPreview.contextPages ? `±${downloadPreview.contextPages} nearby` : "Matching pages only"}</em>
                      </summary>
                      <div className="sheetFoldBody">
                        <Stepper
                          label="Nearby pages"
                          hint="Pages before and after each match"
                          value={downloadPreview.contextPages}
                          max={MAX_CONTEXT_PAGE_RADIUS}
                          onChange={(n) =>
                            setDownloadPreview((prev) => (prev ? { ...prev, contextPages: normalizeContextPageRadius(n) } : prev))
                          }
                        />
                      </div>
                    </details>

                    <form
                      className="sheetField"
                      onSubmit={(event) => {
                        event.preventDefault();
                        chooseGranthPages();
                      }}
                    >
                      <label htmlFor="granth-pages-input">Choose by granth page</label>
                      <div className="sheetFieldRow">
                        <input
                          id="granth-pages-input"
                          inputMode="numeric"
                          placeholder="Type page numbers"
                          value={downloadPreview.granthPagesInput}
                          onChange={(event) => {
                            const value = event.target.value;
                            setDownloadPreview((prev) => (prev ? { ...prev, granthPagesInput: value } : prev));
                          }}
                        />
                        <button type="submit" className="sheetFieldButton">Choose</button>
                      </div>
                      <p className="sheetSmall">
                        {downloadPreview.granthPagesNote ??
                          "Type the page numbers printed in the book — any pages, with or without the word (for example: 86 88 301-303) — and press Choose. Those pages are added to the list below and ticked; then press “Full PDF” at the bottom to download them."}
                      </p>
                    </form>

                    <section className="sheetSection">
                      <div className="sheetSectionHead">
                        <h3>Pages</h3>
                        <div className="sheetLinks">
                          <button type="button" onClick={() => setPreviewPages((pages, preview) => preview.pages.forEach((p) => pages.add(p.page_number)))}>
                            All
                          </button>
                          <button type="button" onClick={() => setPreviewPages((pages) => pages.clear())}>
                            None
                          </button>
                        </div>
                      </div>
                      <div className="sheetList">
                        {pageRows.map((page) => {
                          return (
                            <label key={page.page_number} className="sheetRow">
                              <input
                                type="checkbox"
                                checked={selectedSet.has(page.page_number)}
                                onChange={(event) =>
                                  setPreviewPages((pages) => (event.target.checked ? pages.add(page.page_number) : pages.delete(page.page_number)))
                                }
                              />
                              <span className="sheetRowMain">
                                <strong>
                                  {page.printed_page ? `Page ${page.printed_page}` : `PDF page ${page.page_number}`}
                                </strong>
                                {page.printed_page ? <small>PDF page {page.page_number}</small> : null}
                                {page.occurrence_count > 0 ? (
                                  <span className="indic">
                                    {ringAll(page.snippet, downloadPreview.queries, downloadPreview.matchMode, downloadPreview.scripts)}
                                  </span>
                                ) : (
                                  <small>Chosen by page number; the word is not on this page.</small>
                                )}
                              </span>
                              <span className="sheetRowSide">
                                {page.occurrence_count > 0 ? plural(page.occurrence_count, "match", "matches") : "No match"}
                              </span>
                            </label>
                          );
                        })}
                      </div>
                    </section>

                    <DownloadDeliveryDialog
                      open={deliveryFormat !== null}
                      title={EXPORT_INFO[deliveryFormat ?? "pdf"].label}
                      extension={EXPORT_INFO[deliveryFormat ?? "pdf"].ext}
                      suggestedName={suggestFileName(deliveryFormat ?? "pdf", downloadPreview.queries[0] ?? "", downloadPreview.bookNo || downloadPreview.title)}
                      extra={usesCsvColumns(deliveryFormat) ? <CsvColumnPicker columns={csvColumns} onChange={setCsvColumns} /> : null}
                      fileLabel={
                        deliveryFormat === "pdf" || deliveryFormat === null
                          ? `${plural(finalPageCount, "PDF page")}`
                          : `${plural(selectedCount, "chosen page")}, one row per matching ${usesCsvColumns(deliveryFormat) || deliveryFormat === "linelist" ? "line" : "word"}`
                      }
                      busy={busy}
                      error={downloadPreview.error}
                      onClose={() => setDeliveryFormat(null)}
                      onDownload={(fileName) => void downloadMatchedPages(deliveryFormat ?? "pdf", "download", fileName)}
                      onEmail={(email, fileName) => void downloadMatchedPages(deliveryFormat ?? "pdf", "email", fileName, email)}
                    />
                  </>
                ) : null}
              </Sheet>
            );
          })()
        : null}

      <SearchExportDialog
        open={exportDialogOpen}
        queries={summary?.queries ?? []}
        matchMode={summary?.matchMode ?? searchMode}
        scripts={summary?.scripts ?? null}
        granthIds={summary?.granthIds ?? []}
        scopeLabel={summary ? summary.scopeLabel.replace(/^./, (c) => c.toUpperCase()) : "All granths"}
        onClose={() => setExportDialogOpen(false)}
      />
      <PdfPageDialog target={pdfTarget} onClose={() => setPdfTarget(null)} />
    </main>
  );
}
