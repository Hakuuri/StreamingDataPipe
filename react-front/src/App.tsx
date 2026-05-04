import { useState } from 'react'
import './App.css'

function App() {
  const [selectedFile, setSelectedFile] = useState<File | null>(null)
  const [question, setQuestion] = useState('')
  const [streamedAnswer, setStreamedAnswer] = useState('')
  const [isLoading, setIsLoading] = useState(false)
  const [errorMessage, setErrorMessage] = useState('')
  const displayedAnswer = streamedAnswer
    .replace(/\r\n/g, '\n')
    .replace(/\\n/g, '\n')
    .split('\n')
    .map((line) => line.replace(/^data:\s?/, '').replace(/^event:\s?/, ''))
    .filter((line) => line.trim() !== 'done' && line.trim() !== '[DONE]')
    .join('\n')

  const handleSubmit = async (event: React.SyntheticEvent<HTMLFormElement>) => {
    event.preventDefault()

    if (!selectedFile) {
      setErrorMessage('Veuillez selectionner un fichier PDF.')
      return
    }

    setIsLoading(true)
    setErrorMessage('')
    setStreamedAnswer('')

    try {
      const formData = new FormData()
      formData.append('file', selectedFile)
      formData.append('question', question)

      const response = await fetch('/ask_question_on_pdf', {
        method: 'POST',
        body: formData,
      })

      if (!response.ok) {
        throw new Error(`Erreur API (${response.status})`)
      }

      const reader = response.body?.getReader()
      if (!reader) {
        throw new Error('Le flux de reponse est indisponible.')
      }

      const decoder = new TextDecoder()
      let sseBuffer = ''
      let streamCompleted = false

      const processSseEvent = (rawEvent: string) => {
        const lines = rawEvent.split(/\r?\n/)
        const dataLines: string[] = []
        let eventName = ''

        for (const line of lines) {
          if (line.startsWith('event:')) {
            eventName = line.slice('event:'.length).trim()
            continue
          }

          if (line.startsWith('data:')) {
            const payload = line.slice('data:'.length)
            dataLines.push(payload.startsWith(' ') ? payload.slice(1) : payload)
          }
        }

        if (dataLines.length === 0) {
          return
        }

        const payload = dataLines
          .join('\n')
          .replace(/\r\n/g, '\n')
          .replace(/\\n/g, '\n')
          .split('\n')
          .map((line) => line.replace(/^data:\s?/, '').replace(/^event:\s?/, ''))
          .join('\n')

        if (eventName === 'done' || payload === '[DONE]') {
          streamCompleted = true
          return
        }

        setStreamedAnswer((previous) => previous + payload)
      }

      while (true) {
        const { done, value } = await reader.read()
        if (done) {
          break
        }

        sseBuffer += decoder.decode(value, { stream: true })
        const events = sseBuffer.split(/\r?\n\r?\n/)
        sseBuffer = events.pop() ?? ''

        for (const eventBlock of events) {
          if (streamCompleted) {
            break
          }
          processSseEvent(eventBlock)
        }

        if (streamCompleted) {
          break
        }
      }

      sseBuffer += decoder.decode()
      if (sseBuffer.trim()) {
        processSseEvent(sseBuffer)
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Erreur inconnue.'
      setErrorMessage(message)
    } finally {
      setIsLoading(false)
    }
  }

  return (
    <main className="app-shell">
      <section className="panel">
        <h1>Question sur PDF</h1>
        <p className="subtitle">
          Uploadez un PDF, posez une question et visualisez la reponse streamee en direct.
        </p>

        <form className="qa-form" onSubmit={handleSubmit}>
          <label className="field">
            <span>Fichier PDF</span>
            <input
              type="file"
              accept=".pdf,application/pdf"
              onChange={(event) => {
                const file = event.target.files?.[0] ?? null
                setSelectedFile(file)
                if (file) {
                  setErrorMessage('')
                }
              }}
            />
          </label>

          <label className="field">
            <span>Question</span>
            <textarea
              rows={4}
              placeholder="Ex: Quel est le resume de la section 2 ?"
              value={question}
              onChange={(event) => setQuestion(event.target.value)}
            />
          </label>

          <button type="submit" disabled={!selectedFile || isLoading}>
            {isLoading ? 'Streaming en cours...' : 'Envoyer'}
          </button>
        </form>

        {errorMessage ? <p className="error">{errorMessage}</p> : null}

        <label className="field result">
          <span>Reponse streamee</span>
          <textarea
            rows={12}
            readOnly
            value={displayedAnswer}
            placeholder="La reponse apparaitra ici, chunk par chunk."
          />
        </label>
      </section>
    </main>
  )
}

export default App
