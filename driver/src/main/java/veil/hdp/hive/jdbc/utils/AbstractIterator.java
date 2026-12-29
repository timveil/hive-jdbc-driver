/*
 *    Copyright 2018 Timothy J Veil
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

package veil.hdp.hive.jdbc.utils;

import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * An iterator whose subclasses compute one element at a time and call {@link #endOfData()} when there are no more.
 * It replaces Guava's class of the same name, which was the only reason this driver needed all of Guava.
 */
public abstract class AbstractIterator<T> implements Iterator<T> {

    private enum State {READY, NOT_READY, DONE, FAILED}

    private State state = State.NOT_READY;
    private T next;

    protected abstract T computeNext();

    protected final T endOfData() {
        state = State.DONE;
        return null;
    }

    @Override
    public final boolean hasNext() {
        switch (state) {
            case DONE:
                return false;
            case READY:
                return true;
            case FAILED:
                throw new IllegalStateException("this iterator failed while computing an earlier element");
            default:
                break;
        }

        // stays FAILED if computeNext throws, so a caller can't keep reading past an error
        state = State.FAILED;
        next = computeNext();

        if (state == State.DONE) {
            return false;
        }

        state = State.READY;
        return true;
    }

    @Override
    public final T next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }

        state = State.NOT_READY;
        T result = next;
        next = null;
        return result;
    }
}
