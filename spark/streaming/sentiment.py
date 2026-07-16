"""
Sentiment Analysis & Keyword Extraction Module
===============================================

Responsibilities:
    1. Load the HuggingFace sentiment model ONCE per executor (singleton).
    2. Load the KeyBERT keyword extractor ONCE per executor (singleton).
    3. Run batch inference via pandas_udf for distributed performance.
    4. Return sentiment label, sentiment score, and keywords.
    5. Add content_length and processing_time metadata.

AI Model:
    cardiffnlp/twitter-roberta-base-sentiment-latest
    - Fine-tuned RoBERTa for 3-class sentiment (Positive/Neutral/Negative).
    - Designed for social media text — ideal for this pipeline.
    - Returns softmax probabilities; we take argmax label and max score.

Keyword Extraction — KeyBERT:
    Why KeyBERT over YAKE or others:
    1. Uses BERT embeddings (sentence-transformers) for semantic understanding,
       not just statistical word frequency patterns like YAKE.
    2. Produces meaningful multi-word keyphrases naturally.
    3. Lightweight and fast for short social media text.
    4. Unsupervised — no training data required.
    5. Handles domain-specific vocabulary well via contextual embeddings.

Loading Strategy:
    - Both models are loaded at MODULE LEVEL using lazy singletons.
    - They are initialized on first use within each executor JVM.
    - Subsequent micro-batches on the same executor reuse the loaded models.
    - This avoids the catastrophic performance penalty of reloading ~500MB
      of model weights on every micro-batch.

Connections:
    - Receives: Cleaned DataFrame conforming to NORMALIZED_SCHEMA (from cleaner.py).
    - Returns:  Enriched DataFrame conforming to SILVER_SCHEMA.
    - Called by: kafka_stream.py (main orchestrator).
    - Output consumed by: silver_writer.py and postgres_writer.py.
"""

import os
# Configure HuggingFace cache to write to a writable /tmp path on cluster executors
os.environ["HF_HOME"] = "/tmp/huggingface_cache"
os.environ["TRANSFORMERS_CACHE"] = "/tmp/huggingface_cache"

import logging
import json
from typing import Optional, List, Tuple

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    pandas_udf,
    current_timestamp,
    length,
    coalesce,
    lit,
)
from pyspark.sql.types import (
    StringType,
    FloatType,
    ArrayType,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Model Singletons (loaded ONCE per executor)
# ---------------------------------------------------------------------------
# These globals live in the Python process on each Spark executor.
# They are initialized on first invocation and reused across micro-batches.
# ---------------------------------------------------------------------------

_sentiment_pipeline = None
_keyword_model = None


import shutil

def _get_local_container_path(project_path: str, temp_subfolder: str) -> str:
    """
    If the model path is on a mounted volume (like /project), copy it to
    a local container path (like /tmp/...) to avoid memory-mapping (mmap)
    permission errors on Windows mounts, and return the local path.
    """
    if os.path.exists(project_path):
        container_local_path = f"/tmp/{temp_subfolder}"
        if not os.path.exists(container_local_path):
            logger.info(f"Copying {project_path} to {container_local_path} to avoid volume mapping issues...")
            os.makedirs(container_local_path, exist_ok=True)
            for item in os.listdir(project_path):
                s = os.path.join(project_path, item)
                d = os.path.join(container_local_path, item)
                if os.path.isdir(s):
                    shutil.copytree(s, d)
                else:
                    shutil.copy2(s, d)
            logger.info(f"Copy complete. Model is now at: {container_local_path}")
        return container_local_path
    return project_path


def _get_sentiment_pipeline():
    """
    Lazy-load the HuggingFace sentiment analysis pipeline.

    Uses a module-level singleton to avoid reloading the model
    on every micro-batch. Thread-safe due to Python's GIL.
    """
    global _sentiment_pipeline
    if _sentiment_pipeline is None:
        logger.info("Loading HuggingFace sentiment model (first call on this executor)...")
        from transformers import pipeline as hf_pipeline

        # Check if local model directory exists to bypass Hugging Face Hub redirect bugs on Python 3.6
        local_model_path = "/project/ai_models/sentiment_model"
        if os.path.exists(local_model_path):
            local_model_path = _get_local_container_path(local_model_path, "sentiment_model")
            logger.info(f"Loading sentiment model from local path: {local_model_path}")
            model_identifier = local_model_path
        else:
            logger.info("Local sentiment model not found. Attempting to download from HuggingFace Hub...")
            model_identifier = "cardiffnlp/twitter-roberta-base-sentiment-latest"

        _sentiment_pipeline = hf_pipeline(
            "sentiment-analysis",
            model=model_identifier,
            tokenizer=model_identifier,
            use_fast=False,  # Bypass tokenizer version incompatibility by using the Python-based tokenizer
            max_length=512,
            truncation=True,
            batch_size=32,
        )
        logger.info("Sentiment model loaded successfully.")
    return _sentiment_pipeline


def _get_keyword_model():
    """
    Lazy-load the KeyBERT keyword extraction model.

    KeyBERT uses sentence-transformers under the hood.
    The 'all-MiniLM-L6-v2' model provides a good balance
    between speed and quality for keyword extraction.
    """
    global _keyword_model
    if _keyword_model is None:
        logger.info("Loading KeyBERT model (first call on this executor)...")
        from keybert import KeyBERT

        # Check if local model directory exists to bypass Hugging Face Hub redirect bugs on Python 3.6
        local_keyword_path = "/project/ai_models/keyword_model"
        if os.path.exists(local_keyword_path):
            local_keyword_path = _get_local_container_path(local_keyword_path, "keyword_model")
            logger.info(f"Loading KeyBERT model from local path: {local_keyword_path}")
            _keyword_model = KeyBERT(model=local_keyword_path)
        else:
            logger.info("Local KeyBERT model not found. Attempting to download from HuggingFace Hub...")
            _keyword_model = KeyBERT(model="all-MiniLM-L6-v2")
            
        logger.info("KeyBERT model loaded successfully.")
    return _keyword_model


# ---------------------------------------------------------------------------
# Label Mapping
# ---------------------------------------------------------------------------
# The cardiffnlp model returns labels: negative, neutral, positive.
# We normalize them to title case for clean downstream display.
# ---------------------------------------------------------------------------

_LABEL_MAP = {
    "negative": "Negative",
    "neutral": "Neutral",
    "positive": "Positive",
    # Fallback for any unexpected labels
    "NEGATIVE": "Negative",
    "NEUTRAL": "Neutral",
    "POSITIVE": "Positive",
}


# ---------------------------------------------------------------------------
# Pandas UDFs for Distributed Inference
# ---------------------------------------------------------------------------

@pandas_udf(StringType())
def predict_sentiment_label(content_series: pd.Series) -> pd.Series:
    """
    Batch-predict sentiment labels for a pandas Series of text.

    Args:
        content_series: Series of content strings.

    Returns:
        Series of sentiment labels (Positive / Neutral / Negative).
    """
    pipe = _get_sentiment_pipeline()
    results = []

    texts = content_series.fillna("").tolist()
    # Process non-empty texts through the model
    valid_texts = []
    valid_indices = []
    for i, text in enumerate(texts):
        text = str(text).strip()
        if text:
            valid_texts.append(text[:512])  # Truncate to model max
            valid_indices.append(i)

    # Initialize all results as Neutral (default for empty text)
    labels = ["Neutral"] * len(texts)

    if valid_texts:
        try:
            predictions = pipe(valid_texts)
            for idx, pred in zip(valid_indices, predictions):
                raw_label = pred["label"].lower()
                labels[idx] = _LABEL_MAP.get(raw_label, "Neutral")
        except Exception as e:
            logger.error("Sentiment prediction failed: %s", str(e))
            # Keep defaults (Neutral) on failure

    return pd.Series(labels)


@pandas_udf(FloatType())
def predict_sentiment_score(content_series: pd.Series) -> pd.Series:
    """
    Batch-predict sentiment confidence scores for a pandas Series of text.

    Args:
        content_series: Series of content strings.

    Returns:
        Series of float scores (0.0 to 1.0).
    """
    pipe = _get_sentiment_pipeline()

    texts = content_series.fillna("").tolist()
    valid_texts = []
    valid_indices = []
    for i, text in enumerate(texts):
        text = str(text).strip()
        if text:
            valid_texts.append(text[:512])
            valid_indices.append(i)

    scores = [0.0] * len(texts)

    if valid_texts:
        try:
            predictions = pipe(valid_texts)
            for idx, pred in zip(valid_indices, predictions):
                scores[idx] = round(float(pred["score"]), 4)
        except Exception as e:
            logger.error("Sentiment scoring failed: %s", str(e))

    return pd.Series(scores, dtype="float32")


@pandas_udf(ArrayType(StringType()))
def extract_keywords(content_series: pd.Series) -> pd.Series:
    """
    Extract top keywords from each text using KeyBERT.

    Args:
        content_series: Series of content strings.

    Returns:
        Series of string arrays (lists of keywords).
    """
    kw_model = _get_keyword_model()
    results = []

    for text in content_series:
        text = str(text).strip() if pd.notna(text) else ""
        if len(text) < 10:
            # Too short for meaningful keyword extraction
            results.append([])
            continue

        try:
            keywords = kw_model.extract_keywords(
                text,
                keyphrase_ngram_range=(1, 2),
                stop_words="english",
                top_n=5,
                use_mmr=True,      # Maximal Marginal Relevance for diversity
                diversity=0.5,
            )
            # keywords is a list of (keyword, score) tuples
            results.append([kw[0].lower() for kw in keywords])
        except Exception as e:
            logger.warning("Keyword extraction failed for text: %s", str(e))
            results.append([])

    return pd.Series(results)


# ---------------------------------------------------------------------------
# Main Enrichment Function
# ---------------------------------------------------------------------------

def enrich_with_sentiment(df: DataFrame) -> DataFrame:
    """
    Enrich a cleaned DataFrame with sentiment analysis and keyword extraction.

    This function applies three pandas_udf operations:
        1. predict_sentiment_label  -> 'sentiment' column
        2. predict_sentiment_score  -> 'sentiment_score' column
        3. extract_keywords         -> 'keywords' column

    And adds metadata columns:
        4. content_length           -> length of content string
        5. processing_time          -> current timestamp

    Args:
        df: Cleaned DataFrame conforming to NORMALIZED_SCHEMA.

    Returns:
        DataFrame conforming to SILVER_SCHEMA with all enrichment columns.
    """
    logger.info("Starting sentiment analysis and keyword extraction.")

    # Use content for analysis; fall back to title if content is empty
    analysis_text = coalesce(col("content"), col("title"), lit(""))

    enriched_df = (
        df
        # Sentiment label: Positive / Neutral / Negative
        .withColumn("sentiment", predict_sentiment_label(analysis_text))

        # Sentiment confidence score: 0.0 to 1.0
        .withColumn("sentiment_score", predict_sentiment_score(analysis_text))

        # Keyword extraction: array of strings
        .withColumn("keywords", extract_keywords(analysis_text))

        # Metadata: content length
        .withColumn(
            "content_length",
            length(coalesce(col("content"), lit(""))).cast("int")
        )

        # Metadata: processing timestamp
        .withColumn("processing_time", current_timestamp())
    )

    # Select columns in SILVER_SCHEMA order
    result_df = enriched_df.select(
        "id", "source", "brand", "title", "content",
        "published_at", "url", "ingestion_time",
        "sentiment", "sentiment_score", "keywords",
        "content_length", "processing_time",
    )

    logger.info("Sentiment enrichment complete.")
    return result_df
